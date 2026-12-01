package redis

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/otel"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
	"github.com/redis/go-redis/v9/push"
)

// PubSub implements Pub/Sub commands as described in
// https://redis.io/docs/latest/develop/pubsub. Message receiving is NOT safe
// for concurrent use by multiple goroutines.
//
// PubSub automatically reconnects to Redis Server and resubscribes
// to the channels in case of network errors.
type PubSub struct {
	opt *Options
	// rec is the creating client's recorder; nil (a PubSub built without a
	// client) records to the global recorder. Read through recorder().
	rec otel.Recorder

	newConn   func(ctx context.Context, addr string, channels []string, onInit ...func(*pool.Conn)) (*pool.Conn, error)
	closeConn func(*pool.Conn) error

	mu        sync.Mutex
	cn        *pool.Conn
	channels  map[string]struct{}
	patterns  map[string]struct{}
	schannels map[string]struct{}

	closed bool
	exit   chan struct{}

	// stickyErr is set when PubSub is constructed in a failed state (e.g. Ring
	// shard lookup failure). Subsequent operations return this error instead of
	// panicking at construction time.
	stickyErr error

	cmd *Cmd

	chOnce sync.Once
	msgCh  *channel
	allCh  *channel

	// Push notification processor for handling generic push notifications
	pushProcessor push.NotificationProcessor
	// processorFor, when set, picks the push processor for a given connection
	// instead of pushProcessor. MultiDB sets it: the connections of one
	// PubSub may be owned by different member clients over its lifetime, and
	// a push must be handled by the processor of the member that owns the
	// connection it arrived on.
	processorFor func(*pool.Conn) push.NotificationProcessor

	// Cleanup callback for maintenanceNotifications upgrade tracking
	onClose func()

	// In-place re-authentication pending reply count (RESP3)
	authPending int

	// subBatches is the FIFO ledger of subscription-family commands written
	// through _subscribe whose receipts have not yet been settled by the
	// exclusive Receive reader. _subscribe only records batches (the pending
	// claims) and never reads a reply; ReceiveTimeout settles them as frames
	// arrive. A definitive permission rejection evicts the batch's channels
	// from the registration maps so reconnect replay never resends them.
	// Guarded by mu.
	subBatches []*subBatch

	// permErr holds the first definitive permanent subscription failure
	// reconciled from a receipt (e.g. a Redis ACL NOPERM). It is sticky for
	// the handle's lifetime and exposed via PermanentErr for tests/inspection.
	// Guarded by mu.
	permErr error
}

// subBatch records one subscription-family command and the channels it was
// sent with. A SUBSCRIBE with N channels yields one confirmation frame per
// channel on success; a server may instead answer the whole command with a
// single error (Redis 8 rejects an ACL-denied multi-channel batch atomically,
// as verified against Redis 8.0). The Receive loop settles the batch frame by
// frame and attributes a terminal error to the batch as a whole.
type subBatch struct {
	// kind is the command/reply family: subscribe, psubscribe, ssubscribe,
	// unsubscribe, punsubscribe or sunsubscribe.
	kind string
	// channels are the command arguments in wire order. Empty for a
	// zero-argument unsubscribe, which still produces one confirmation.
	channels []string
	// cn is the connection generation the command was written on. Batches
	// bound to a closed/replaced generation are pruned during settlement
	// and cleared in closeTheCn.
	cn *pool.Conn
	// received is the number of subscription-family frames settled against
	// this batch.
	received int
}

// expectedReceipts reports how many subscription-family frames the command
// produces on a fully successful reply stream.
func (b *subBatch) expectedReceipts() int {
	if n := len(b.channels); n > 0 {
		return n
	}
	return 1
}

// subReplyIdentity extracts the family and channel from a parsed
// subscription/unsubscription confirmation array. It mirrors the parsing in
// newMessage but is used by the receipt ledger.
func subReplyIdentity(reply interface{}) (kind, channel string, ok bool) {
	arr, ok := reply.([]interface{})
	if !ok || len(arr) < 2 {
		return "", "", false
	}
	kind, ok = arr[0].(string)
	if !ok {
		return "", "", false
	}
	switch kind {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe",
		"ssubscribe", "sunsubscribe":
	default:
		return "", "", false
	}
	// The channel can be nil for a zero-argument unsubscribe.
	channel, _ = arr[1].(string)
	return kind, channel, true
}

// isPermanentPubSubError reports whether a Receive error is a definitive,
// non-transport subscription failure that reconnecting with the same state
// will not heal — today this is a Redis ACL permission denial (NOPERM).
// The Channel pump closes its output channel on such errors instead of
// retrying forever. Transport failures (EOF/reset, deadlines, context
// cancellation) and retryable server errors return false and keep the
// reconnect/retry path alive so self-healing subscriptions are not killed.
func isPermanentPubSubError(err error) bool {
	return proto.IsPermissionError(err)
}

// PermanentErr returns the first definitive permanent subscription failure
// reconciled by the Receive loop (for example an ACL NOPERM), or nil if no
// such receipt has been processed.
func (c *PubSub) PermanentErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.permErr
}

// appendSubBatchLocked records the pending receipts for one subscription
// command. The caller must hold c.mu; every _subscribe caller does.
func (c *PubSub) appendSubBatchLocked(cn *pool.Conn, kind string, channels []string) {
	c.subBatches = append(c.subBatches, &subBatch{
		kind:     kind,
		channels: append([]string(nil), channels...),
		cn:       cn,
	})
}

// pruneSubBatchesForConnLocked drops ledger entries bound to a connection
// generation other than cn (for example a failed dial/resubscribe whose conn
// was closed before c.cn was installed). Caller holds c.mu.
func (c *PubSub) pruneSubBatchesForConnLocked(cn *pool.Conn) {
	if len(c.subBatches) == 0 {
		return
	}
	kept := c.subBatches[:0]
	for _, batch := range c.subBatches {
		if batch.cn == cn {
			kept = append(kept, batch)
		}
	}
	c.subBatches = kept
}

// settleSubReply accounts for one successfully parsed subscription-family
// reply. Confirmation frames are FIFO and echo the command verb; advancing
// the matching batch keeps the ledger aligned so a later error is attributed
// to the correct command. This runs on the exclusive Receive reader.
func (c *PubSub) settleSubReply(cn *pool.Conn, reply interface{}) {
	kind, _, ok := subReplyIdentity(reply)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneSubBatchesForConnLocked(cn)
	for i, batch := range c.subBatches {
		if batch.cn != cn || batch.kind != kind {
			continue
		}
		batch.received++
		if batch.received >= batch.expectedReceipts() {
			c.subBatches = append(c.subBatches[:i], c.subBatches[i+1:]...)
		}
		return
	}
}

// settleSubReadError accounts for a reply that decoded as an error. A
// definitive permission error (ACL NOPERM) rejects the earliest outstanding
// subscription command on this connection: its channels are evicted from the
// registration maps so reconnect replay and the newConn channel list never
// resend them, and the permanent cause is recorded for the Channel pump.
// Transport errors and other server errors do not evict anything — transient
// jitter must not be counted as a rejection; the existing reconnect path
// replays the registration and the Channel keeps running.
func (c *PubSub) settleSubReadError(cn *pool.Conn, err error) {
	if err == nil || !proto.IsPermissionError(err) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneSubBatchesForConnLocked(cn)
	for i, batch := range c.subBatches {
		if batch.cn != cn {
			continue
		}
		c.rejectSubBatchLocked(batch, err)
		c.subBatches = append(c.subBatches[:i], c.subBatches[i+1:]...)
		return
	}
	// A NOPERM answering a non-subscription command (e.g. a health PING) is
	// still a permanent failure for this handle's Channel.
	if c.permErr == nil {
		c.permErr = err
	}
}

// rejectSubBatchLocked evicts a rejected batch's channels from the matching
// registration map and records the permanent cause. Caller holds c.mu.
func (c *PubSub) rejectSubBatchLocked(batch *subBatch, cause error) {
	var registry map[string]struct{}
	switch batch.kind {
	case "psubscribe", "punsubscribe":
		registry = c.patterns
	case "ssubscribe", "sunsubscribe":
		registry = c.schannels
	default: // "subscribe" and "unsubscribe"
		registry = c.channels
	}
	for _, channel := range batch.channels {
		delete(registry, channel)
	}
	if c.permErr == nil {
		c.permErr = fmt.Errorf("redis: pubsub %s rejected: %w", batch.kind, cause)
	}
	internal.Logger.Printf(context.Background(),
		"redis: pubsub %s channels %v rejected permanently: %v",
		batch.kind, batch.channels, cause)
}

func (c *PubSub) init() {
	c.exit = make(chan struct{})
}

func (c *PubSub) recorder() otel.Recorder {
	if c.rec == nil {
		return otel.Scoped(nil)
	}
	return c.rec
}

func (c *PubSub) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	channels := slices.Collect(maps.Keys(c.channels))
	channels = append(channels, slices.Collect(maps.Keys(c.patterns))...)
	channels = append(channels, slices.Collect(maps.Keys(c.schannels))...)
	return fmt.Sprintf("PubSub(%s)", strings.Join(channels, ", "))
}

func (c *PubSub) connWithLock(ctx context.Context) (*pool.Conn, error) {
	c.mu.Lock()
	cn, err := c.conn(ctx, nil)
	c.mu.Unlock()
	return cn, err
}

func (c *PubSub) conn(ctx context.Context, newChannels []string) (*pool.Conn, error) {
	if c.closed {
		return nil, pool.ErrClosed
	}
	if c.stickyErr != nil {
		return nil, c.stickyErr
	}
	if c.cn != nil {
		return c.cn, nil
	}

	if c.opt.Addr == "" {
		// TODO(maintenanceNotifications):
		// this is probably cluster client
		// c.newConn will ignore the addr argument
		// will be changed when we have maintenanceNotifications upgrades for cluster clients
		c.opt.Addr = internal.RedisNull
	}

	// Include c.schannels so reconnect-time routing of an SSubscribe-only
	// PubSub picks the slot owner (channels[0] in ClusterClient.pubSub()'s
	// newConn closure) instead of a random node.
	// See https://github.com/redis/go-redis/issues/3806.
	// c.patterns is intentionally NOT included: patterns are not slot-
	// addressable, and adding them would force PSubscribe-only PubSubs to
	// pin to a single node based on pattern-string hash, regressing the
	// existing random-node behaviour.
	channels := slices.Collect(maps.Keys(c.channels))
	channels = append(channels, slices.Collect(maps.Keys(c.schannels))...)
	channels = append(channels, newChannels...)

	cn, err := c.newConn(ctx, c.opt.Addr, channels, func(cn *pool.Conn) {
		// Bind the callback to this connection so a re-auth scheduled for it
		// never reaches a replacement connection (see PubSub.reauth).
		cn.SetPubSubReAuth(func(username, password string) error {
			return c.reauth(cn, username, password)
		})
	})
	if err != nil {
		return nil, err
	}

	if err := c.resubscribe(ctx, cn); err != nil {
		_ = c.closeConn(cn)
		return nil, err
	}

	c.cn = cn
	return cn, nil
}

func (c *PubSub) writeCmd(ctx context.Context, cn *pool.Conn, cmd Cmder) error {
	return cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, cmd)
	})
}

func (c *PubSub) resubscribe(ctx context.Context, cn *pool.Conn) error {
	var firstErr error

	if len(c.channels) > 0 {
		firstErr = c._subscribe(ctx, cn, "subscribe", slices.Collect(maps.Keys(c.channels)))
	}

	if len(c.patterns) > 0 {
		err := c._subscribe(ctx, cn, "psubscribe", slices.Collect(maps.Keys(c.patterns)))
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if len(c.schannels) > 0 {
		err := c._subscribe(ctx, cn, "ssubscribe", slices.Collect(maps.Keys(c.schannels)))
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

func (c *PubSub) _subscribe(
	ctx context.Context, cn *pool.Conn, redisCmd string, channels []string,
) error {
	args := make([]interface{}, 0, 1+len(channels))
	args = append(args, redisCmd)
	for _, channel := range channels {
		args = append(args, channel)
	}
	cmd := NewSliceCmd(ctx, args...)
	// Record the pending claims before writing: _subscribe stays write-only;
	// the receipts are read exclusively by ReceiveTimeout, which settles the
	// ledger. Every caller already holds c.mu.
	c.appendSubBatchLocked(cn, redisCmd, channels)
	return c.writeCmd(ctx, cn, cmd)
}

func (c *PubSub) releaseConnWithLock(
	ctx context.Context,
	cn *pool.Conn,
	err error,
	allowTimeout bool,
) {
	c.mu.Lock()
	c.releaseConn(ctx, cn, err, allowTimeout)
	c.mu.Unlock()
}

func (c *PubSub) releaseConn(ctx context.Context, cn *pool.Conn, err error, allowTimeout bool) {
	if c.cn != cn {
		return
	}

	if !cn.IsUsable() || cn.ShouldHandoff() {
		c.reconnect(ctx, fmt.Errorf("pubsub: connection is not usable"))
		return
	}

	if isBadConn(err, allowTimeout, c.opt.Addr) {
		c.reconnect(ctx, err)
	}
}

// forceReconnect closes the current connection and re-dials through the
// PubSub's connection factory, resubscribing to all channels and patterns.
// MultiDBClient uses it to move subscriptions to the new active database after
// a failover.
func (c *PubSub) forceReconnect(ctx context.Context, reason error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	// A canceled ctx means a newer switch superseded this one; its own
	// reconnect may already hold the new connection.
	if ctx.Err() != nil {
		return
	}
	// Nothing to move: an empty handle dials lazily on first use.
	if c.cn == nil && len(c.channels) == 0 && len(c.patterns) == 0 && len(c.schannels) == 0 {
		return
	}
	c.reconnect(ctx, reason)
}

func (c *PubSub) reconnect(ctx context.Context, reason error) {
	if c.cn != nil && c.cn.ShouldHandoff() {
		newEndpoint := c.cn.GetHandoffEndpoint()
		// If new endpoint is NULL, use the original address
		if newEndpoint == internal.RedisNull {
			newEndpoint = c.opt.Addr
		}

		if newEndpoint != "" {
			// Update the address in the options
			oldAddr := c.cn.RemoteAddr().String()
			c.opt.Addr = newEndpoint
			internal.Logger.Printf(ctx, "pubsub: reconnecting to new endpoint %s (was %s)", newEndpoint, oldAddr)
		}
	}
	_ = c.closeTheCn(reason)
	_, _ = c.conn(ctx, nil)
}

func (c *PubSub) closeTheCn(reason error) error {
	if c.cn == nil {
		return nil
	}
	c.cn.SetPubSubReAuth(nil)
	c.authPending = 0
	c.cmd = nil
	// All ledger entries belong to the closing connection generation; its
	// replies can no longer be read. A following reconnect re-enqueues the
	// confirmed registration via resubscribe.
	c.subBatches = nil
	err := c.closeConn(c.cn)
	c.cn = nil
	return err
}

func (c *PubSub) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return pool.ErrClosed
	}
	c.closed = true
	close(c.exit)

	// Call cleanup callback if set
	if c.onClose != nil {
		c.onClose()
	}

	return c.closeTheCn(pool.ErrClosed)
}

// Subscribe the client to the specified channels. It returns
// empty subscription if there are no channels.
func (c *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "subscribe", channels...)
	if c.channels == nil {
		c.channels = make(map[string]struct{})
	}
	for _, s := range channels {
		c.channels[s] = struct{}{}
	}
	return err
}

// PSubscribe the client to the given patterns. It returns
// empty subscription if there are no patterns.
func (c *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "psubscribe", patterns...)
	if c.patterns == nil {
		c.patterns = make(map[string]struct{})
	}
	for _, s := range patterns {
		c.patterns[s] = struct{}{}
	}
	return err
}

// SSubscribe Subscribes the client to the specified shard channels.
func (c *PubSub) SSubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	err := c.subscribe(ctx, "ssubscribe", channels...)
	if c.schannels == nil {
		c.schannels = make(map[string]struct{})
	}
	for _, s := range channels {
		c.schannels[s] = struct{}{}
	}
	return err
}

// Unsubscribe the client from the given channels, or from all of
// them if none is given.
func (c *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(channels) > 0 {
		for _, channel := range channels {
			delete(c.channels, channel)
		}
	} else {
		// Unsubscribe from all channels.
		clear(c.channels)
	}

	err := c.subscribe(ctx, "unsubscribe", channels...)
	return err
}

// PUnsubscribe the client from the given patterns, or from all of
// them if none is given.
func (c *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(patterns) > 0 {
		for _, pattern := range patterns {
			delete(c.patterns, pattern)
		}
	} else {
		// Unsubscribe from all patterns.
		clear(c.patterns)
	}

	err := c.subscribe(ctx, "punsubscribe", patterns...)
	return err
}

// SUnsubscribe unsubscribes the client from the given shard channels,
// or from all of them if none is given.
func (c *PubSub) SUnsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(channels) > 0 {
		for _, channel := range channels {
			delete(c.schannels, channel)
		}
	} else {
		// Unsubscribe from all channels.
		clear(c.schannels)
	}

	err := c.subscribe(ctx, "sunsubscribe", channels...)
	return err
}

func (c *PubSub) subscribe(ctx context.Context, redisCmd string, channels ...string) error {
	cn, err := c.conn(ctx, channels)
	if err != nil {
		return err
	}

	err = c._subscribe(ctx, cn, redisCmd, channels)
	c.releaseConn(ctx, cn, err, false)
	return err
}

func (c *PubSub) Ping(ctx context.Context, payload ...string) error {
	args := []interface{}{"ping"}
	if len(payload) == 1 {
		args = append(args, payload[0])
	}
	cmd := NewCmd(ctx, args...)

	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c.conn(ctx, nil)
	if err != nil {
		return err
	}

	err = c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	return err
}

// ClientSetName assigns  a namee to the PubSub connection using  CLIENT SETNAME,
// The name is visible in CLIENT LIST output and is useful for debugging
// and identifying connections in a redis instance.
func (c *PubSub) ClientSetName(ctx context.Context, name string) error {
	cmd := NewStatusCmd(ctx, "client", "setname", name)

	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c.conn(ctx, nil)
	if err != nil {
		return err
	}

	err = c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	return err
}

// Subscription received after a successful subscription to channel.
type Subscription struct {
	// Can be "subscribe", "unsubscribe", "psubscribe" or "punsubscribe".
	Kind string
	// Channel name we have subscribed to.
	Channel string
	// Number of channels we are currently subscribed to.
	Count int
}

func (m *Subscription) String() string {
	return fmt.Sprintf("%s: %s", m.Kind, m.Channel)
}

// Message received as result of a PUBLISH command issued by another client.
type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

func (m *Message) String() string {
	return fmt.Sprintf("Message<%s: %s>", m.Channel, m.Payload)
}

// Pong received as result of a PING command issued by another client.
type Pong struct {
	Payload string
}

func (p *Pong) String() string {
	if p.Payload != "" {
		return fmt.Sprintf("Pong<%s>", p.Payload)
	}
	return "Pong"
}

func (c *PubSub) newMessage(ctx context.Context, cn *pool.Conn, reply interface{}) (interface{}, error) {
	switch reply := reply.(type) {
	case string:
		return &Pong{
			Payload: reply,
		}, nil
	case []interface{}:
		switch kind := reply[0].(string); kind {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe":
			// Can be nil in case of "unsubscribe".
			channel, _ := reply[1].(string)
			return &Subscription{
				Kind:    kind,
				Channel: channel,
				Count:   int(reply[2].(int64)),
			}, nil
		case "message", "smessage":
			channel := reply[1].(string)
			sharded := kind == "smessage"
			switch payload := reply[2].(type) {
			case string:
				msg := &Message{
					Channel: channel,
					Payload: payload,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			case []interface{}:
				ss := make([]string, len(payload))
				for i, s := range payload {
					ss[i] = s.(string)
				}
				msg := &Message{
					Channel:      channel,
					PayloadSlice: ss,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			case nil:
				// CLIENT TRACKING ... REDIRECT over RESP2 sends a null instead of
				// the keys on __redis__:invalidate when every key is invalidated
				// (FLUSHALL, FLUSHDB). It arrives with no Payload or PayloadSlice.
				msg := &Message{
					Channel: channel,
				}
				// Record PubSub message received
				c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, sharded)
				return msg, nil
			default:
				return nil, fmt.Errorf("redis: unsupported pubsub message payload: %T", payload)
			}
		case "pmessage":
			channel := reply[2].(string)
			msg := &Message{
				Pattern: reply[1].(string),
				Channel: channel,
				Payload: reply[3].(string),
			}
			// Record PubSub message received (pattern message, not sharded)
			c.recorder().RecordPubSubMessage(ctx, cn, "received", channel, false)
			return msg, nil
		case "pong":
			return &Pong{
				Payload: reply[1].(string),
			}, nil
		default:
			return nil, fmt.Errorf("redis: unsupported pubsub message: %q", kind)
		}
	default:
		return nil, fmt.Errorf("redis: unsupported pubsub message: %#v", reply)
	}
}

// ReceiveTimeout acts like Receive but returns an error if message
// is not received in time. This is low-level API and in most cases
// Channel should be used instead.
func (c *PubSub) ReceiveTimeout(ctx context.Context, timeout time.Duration) (interface{}, error) {
	// Don't hold the lock to allow subscriptions and pings.
	cn, err := c.connWithLock(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.cmd == nil {
		c.cmd = NewCmd(ctx)
	}
	cmd := c.cmd
	c.mu.Unlock()

	for {

		err = cn.WithReader(ctx, timeout, func(rd *proto.Reader) error {
			// To be sure there are no buffered push notifications, we process them before reading the reply
			if err := c.processPendingPushNotificationWithReader(ctx, cn, rd); err != nil {
				// Log the error but don't fail the command execution
				// Push notification processing errors shouldn't break normal Redis operations
				internal.Logger.Printf(ctx, "push: conn[%d] error processing pending notifications before reading reply: %v", cn.GetID(), err)
			}
			return cmd.readReply(rd)
		})

		if err != nil {
			// Settle the receipt ledger from the consumed frame before the
			// generic error/reconnect handling: a NOPERM rejection evicts the
			// channel from the registration table.
			c.settleSubReadError(cn, err)
			if isRedisError(err) {
				c.mu.Lock()
				if c.authPending > 0 {
					c.authPending--
					c.reconnect(ctx, err)
					c.mu.Unlock()
					return nil, err
				}
				c.mu.Unlock()
			}
			c.releaseConnWithLock(ctx, cn, err, timeout > 0)
			return nil, err
		}

		c.mu.Lock()
		if c.authPending > 0 {
			if val, ok := cmd.Val().(string); ok && strings.EqualFold(val, "OK") {
				c.authPending--
				c.mu.Unlock()
				continue
			}
		}
		c.mu.Unlock()

		break
	}

	// The frame is a subscription/unsubscription confirmation (or any other
	// reply). Let the exclusive Receive reader settle the claim ledger so the
	// FIFO batch state stays aligned for subsequent error attribution.
	c.settleSubReply(cn, cmd.Val())

	c.releaseConnWithLock(ctx, cn, err, timeout > 0)

	if err != nil {
		return nil, err
	}

	return c.newMessage(ctx, cn, cmd.Val())
}

// Receive returns a message as a Subscription, Message, Pong or error.
// See PubSub example for details. This is low-level API and in most cases
// Channel should be used instead.
// Receive returns a message as a Subscription, Message, Pong, or an error.
// See PubSub example for details. This is a low-level API and in most cases
// Channel should be used instead.
// This method blocks until a message is received or an error occurs.
// It may return early with an error if the context is canceled, the connection fails,
// or other internal errors occur.
func (c *PubSub) Receive(ctx context.Context) (interface{}, error) {
	return c.ReceiveTimeout(ctx, 0)
}

// ReceiveMessage returns a Message or error ignoring Subscription and Pong
// messages. This is low-level API and in most cases Channel should be used
// instead.
func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	for {
		msg, err := c.Receive(ctx)
		if err != nil {
			return nil, err
		}

		switch msg := msg.(type) {
		case *Subscription:
			// Ignore.
		case *Pong:
			// Ignore.
		case *Message:
			return msg, nil
		default:
			err := fmt.Errorf("redis: unknown message: %T", msg)
			return nil, err
		}
	}
}

func (c *PubSub) getContext() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cmd != nil {
		return c.cmd.ctx
	}
	return context.Background()
}

//------------------------------------------------------------------------------

// Channel returns a Go channel for concurrently receiving messages.
// The channel is closed together with the PubSub. If the Go channel
// is blocked full for 1 minute the message is dropped.
// Receive* APIs can not be used after channel is created.
//
// A subscription receipt that is a definitive permanent error (for example
// Redis ACL NOPERM on the channel) closes the returned channel immediately
// instead of being retried forever; callers can inspect PubSub.PermanentErr.
// Transport errors (connection drops, timeouts) still trigger reconnect and
// resubscribe and do not close the channel.
//
// If the PubSub was created with a sticky error (e.g. Ring subscribe on empty
// ring or shard lookup failure), or if Channel is called after
// ChannelWithSubscriptions, a warning is logged and an already-closed channel is
// returned.
//
// go-redis periodically sends ping messages to test connection health
// and re-subscribes if ping can not received for 1 minute.
func (c *PubSub) Channel(opts ...ChannelOption) <-chan *Message {
	c.mu.Lock()
	if c.stickyErr != nil && !c.closed {
		err := c.stickyErr
		c.mu.Unlock()
		internal.Logger.Printf(context.Background(),
			"redis: Channel returning closed channel due to sticky error: %s", err)
		ch := make(chan *Message)
		close(ch)
		return ch
	}
	c.mu.Unlock()

	c.chOnce.Do(func() {
		c.msgCh = newChannel(c, opts...)
		c.msgCh.initMsgChan()
	})
	if c.msgCh == nil {
		// Already using ChannelWithSubscriptions — return a closed channel
		// instead of panicking so callers can recover (issue #3761).
		// Use Background: getContext reads c.cmd which the other channel's
		// Receive loop may write concurrently (data race under -race).
		internal.Logger.Printf(context.Background(),
			"redis: Channel can't be called after ChannelWithSubscriptions")
		ch := make(chan *Message)
		close(ch)
		return ch
	}
	return c.msgCh.msgCh
}

// ChannelSize is like Channel, but creates a Go channel
// with specified buffer size.
//
// Deprecated: use Channel(WithChannelSize(size)), remove in v9.
func (c *PubSub) ChannelSize(size int) <-chan *Message {
	return c.Channel(WithChannelSize(size))
}

// ChannelWithSubscriptions is like Channel, but message type can be either
// *Subscription or *Message. Subscription messages can be used to detect
// reconnections.
//
// As with Channel, a definitive permanent subscription error (e.g. ACL
// NOPERM) closes the returned channel; transport errors keep the reconnect
// loop alive.
//
// If the PubSub was created with a sticky error (e.g. Ring subscribe on empty
// ring or shard lookup failure), or if ChannelWithSubscriptions is called after
// Channel or ChannelSize, a warning is logged and an already-closed channel is
// returned.
//
// ChannelWithSubscriptions can not be used together with Channel or ChannelSize.
func (c *PubSub) ChannelWithSubscriptions(opts ...ChannelOption) <-chan interface{} {
	c.mu.Lock()
	if c.stickyErr != nil && !c.closed {
		err := c.stickyErr
		c.mu.Unlock()
		internal.Logger.Printf(context.Background(),
			"redis: ChannelWithSubscriptions returning closed channel due to sticky error: %s", err)
		ch := make(chan interface{})
		close(ch)
		return ch
	}
	c.mu.Unlock()

	c.chOnce.Do(func() {
		c.allCh = newChannel(c, opts...)
		c.allCh.initAllChan()
	})
	if c.allCh == nil {
		// Already using Channel — return a closed channel instead of panicking
		// so callers can recover (issue #3761).
		// Use Background: getContext reads c.cmd which the other channel's
		// Receive loop may write concurrently (data race under -race).
		internal.Logger.Printf(context.Background(),
			"redis: ChannelWithSubscriptions can't be called after Channel")
		ch := make(chan interface{})
		close(ch)
		return ch
	}
	return c.allCh.allCh
}

// pushProcessorFor returns the processor for pushes arriving on cn, or nil
// when pushes are not processed on that connection: no RESP3, or no
// processor. With processorFor set (MultiDB), the connection's owner decides
// both, since its protocol and its processor may differ from the ones this
// PubSub was created with.
func (c *PubSub) pushProcessorFor(cn *pool.Conn) push.NotificationProcessor {
	if c.processorFor != nil {
		return c.processorFor(cn)
	}
	if c.opt.Protocol != 3 {
		return nil
	}
	return c.pushProcessor
}

func (c *PubSub) processPendingPushNotificationWithReader(ctx context.Context, cn *pool.Conn, rd *proto.Reader) error {
	processor := c.pushProcessorFor(cn)
	if processor == nil {
		return nil
	}

	// Create handler context with client, connection pool, and connection information
	handlerCtx := c.pushNotificationHandlerContext(cn)
	return processor.ProcessPendingNotifications(ctx, handlerCtx, rd)
}

func (c *PubSub) pushNotificationHandlerContext(cn *pool.Conn) push.NotificationHandlerContext {
	// PubSub doesn't have a client or connection pool, so we pass nil for those
	// PubSub connections are blocking
	return push.NotificationHandlerContext{
		PubSub:     c,
		Conn:       cn,
		IsBlocking: true,
	}
}

type ChannelOption func(c *channel)

// WithChannelSize specifies the Go chan size that is used to buffer incoming messages.
//
// The default is 100 messages.
func WithChannelSize(size int) ChannelOption {
	return func(c *channel) {
		c.chanSize = size
	}
}

// WithChannelHealthCheckInterval specifies the health check interval.
// PubSub will ping Redis Server if it does not receive any messages within the interval.
// To disable health check, use zero interval.
//
// The default is 3 seconds.
func WithChannelHealthCheckInterval(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.checkInterval = d
	}
}

// WithChannelSendTimeout specifies the channel send timeout after which
// the message is dropped.
//
// The default is 60 seconds.
func WithChannelSendTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.chanSendTimeout = d
	}
}

// WithChannelPingTimeout specifies the timeout for the health-check ping.
//
// The default is 5 seconds.
func WithChannelPingTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.pingTimeout = d
	}
}

// WithChannelReconnectTimeout specifies the timeout for reconnecting after
// a failed health-check ping.
//
// The default is 10 seconds.
func WithChannelReconnectTimeout(d time.Duration) ChannelOption {
	return func(c *channel) {
		c.reconnectTimeout = d
	}
}

type channel struct {
	pubSub *PubSub

	msgCh chan *Message
	allCh chan interface{}
	ping  chan struct{}
	// stop is closed when the message pump exits terminally (PubSub close or
	// a permanent subscription error), stopping the health-check goroutine so
	// it does not keep pinging a connection whose reader pump is gone.
	stop chan struct{}

	chanSize         int
	chanSendTimeout  time.Duration
	checkInterval    time.Duration
	pingTimeout      time.Duration
	reconnectTimeout time.Duration
}

func newChannel(pubSub *PubSub, opts ...ChannelOption) *channel {
	c := &channel{
		pubSub: pubSub,

		chanSize:         100,
		chanSendTimeout:  time.Minute,
		checkInterval:    3 * time.Second,
		pingTimeout:      5 * time.Second,
		reconnectTimeout: 10 * time.Second,
		stop:             make(chan struct{}),
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.checkInterval > 0 {
		c.initHealthCheck()
	}
	return c
}

func (c *channel) initHealthCheck() {
	c.ping = make(chan struct{}, 1)

	go func() {
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		for {
			timer.Reset(c.checkInterval)
			select {
			case <-c.ping:
				select {
				case <-timer.C:
				default:
				}
			case <-timer.C:
				ctx, cancel := context.WithTimeout(context.Background(), c.pingTimeout)
				pingErr := c.pubSub.Ping(ctx)
				cancel()

				if pingErr != nil {
					c.pubSub.mu.Lock()
					reconnectCtx, reconnectCancel := context.WithTimeout(context.Background(), c.reconnectTimeout)
					c.pubSub.reconnect(reconnectCtx, pingErr)
					reconnectCancel()
					c.pubSub.mu.Unlock()
				}
			case <-c.stop:
				return
			case <-c.pubSub.exit:
				return
			}
		}
	}()
}

// initMsgChan must be in sync with initAllChan.
func (c *channel) initMsgChan() {
	ctx := context.TODO()
	c.msgCh = make(chan *Message, c.chanSize)

	go func() {
		defer close(c.stop)
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		var errCount int
		for {
			msg, err := c.pubSub.Receive(ctx)
			if err != nil {
				if err == pool.ErrClosed {
					close(c.msgCh)
					return
				}
				if isPermanentPubSubError(err) {
					internal.Logger.Printf(ctx,
						"redis: pubsub %v closed after permanent subscription error: %v", c, err)
					close(c.msgCh)
					return
				}
				if errCount > 0 {
					time.Sleep(100 * time.Millisecond)
				}
				errCount++
				continue
			}

			errCount = 0

			// Any message is as good as a ping.
			select {
			case c.ping <- struct{}{}:
			default:
			}

			switch msg := msg.(type) {
			case *Subscription:
				// Ignore.
			case *Pong:
				// Ignore.
			case *Message:
				timer.Reset(c.chanSendTimeout)
				select {
				case c.msgCh <- msg:
					if !timer.Stop() {
						<-timer.C
					}
				case <-timer.C:
					internal.Logger.Printf(
						ctx, "redis: %v channel is full for %s (message is dropped)",
						c, c.chanSendTimeout,
					)
				}
			default:
				internal.Logger.Printf(ctx, "redis: unknown message type: %T", msg)
			}
		}
	}()
}

// initAllChan must be in sync with initMsgChan.
func (c *channel) initAllChan() {
	ctx := context.TODO()
	c.allCh = make(chan interface{}, c.chanSize)

	go func() {
		defer close(c.stop)
		timer := time.NewTimer(time.Minute)
		timer.Stop()

		var errCount int
		for {
			msg, err := c.pubSub.Receive(ctx)
			if err != nil {
				if err == pool.ErrClosed {
					close(c.allCh)
					return
				}
				if isPermanentPubSubError(err) {
					internal.Logger.Printf(ctx,
						"redis: pubsub %v closed after permanent subscription error: %v", c, err)
					close(c.allCh)
					return
				}
				if errCount > 0 {
					time.Sleep(100 * time.Millisecond)
				}
				errCount++
				continue
			}

			errCount = 0

			// Any message is as good as a ping.
			select {
			case c.ping <- struct{}{}:
			default:
			}

			switch msg := msg.(type) {
			case *Pong:
				// Ignore.
			case *Subscription, *Message:
				timer.Reset(c.chanSendTimeout)
				select {
				case c.allCh <- msg:
					if !timer.Stop() {
						<-timer.C
					}
				case <-timer.C:
					internal.Logger.Printf(
						ctx, "redis: %v channel is full for %s (message is dropped)",
						c, c.chanSendTimeout,
					)
				}
			default:
				internal.Logger.Printf(ctx, "redis: unknown message type: %T", msg)
			}
		}
	}()
}

// reauth re-authenticates target, the connection the credentials update was
// scheduled for.
func (c *PubSub) reauth(target *pool.Conn, username, password string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return pool.ErrClosed
	}
	if c.cn == nil {
		return errors.New("redis: pubsub connection is not ready for re-authentication")
	}
	if c.cn != target {
		// The connection was replaced (reconnect, handoff) after the re-auth
		// was scheduled. The replacement authenticated with the provider's
		// current credentials when it was dialed, so sending AUTH to it here
		// could only apply credentials that are older than that.
		return nil
	}
	cn := c.cn

	if !cn.IsResp3() {
		// When the negotiated protocol is RESP2 (either configured or negotiated
		// as fallback), a subscribed pub/sub connection cannot execute in-place
		// AUTH commands. Safely trigger reconnect rather than in-place AUTH.
		c.reconnect(context.Background(), nil)
		return nil
	}

	ctx := context.Background()
	var cmd *StatusCmd
	if username != "" {
		cmd = NewStatusCmd(ctx, "AUTH", username, password)
	} else {
		cmd = NewStatusCmd(ctx, "AUTH", password)
	}

	err := c.writeCmd(ctx, cn, cmd)
	c.releaseConn(ctx, cn, err, false)
	if err != nil {
		return err
	}
	if c.cn == cn {
		c.authPending++
	}
	return nil
}
