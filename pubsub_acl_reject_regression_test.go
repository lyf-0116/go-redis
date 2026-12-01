package redis

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

// aclRejectFixTCPServer is a minimal Redis-speaking fake over a real
// loopback TCP listener. TCP buffering keeps the scripted handler from
// blocking on reply writes while the PubSub pump is between Receive calls;
// the net.Pipe harness is still used for the single-reader Receive test.
type aclRejectFixTCPServer struct {
	t  *testing.T
	ln net.Listener

	conns atomic.Int32

	// onSubscribe returns the raw reply bytes for a SUBSCRIBE-family command.
	// A nil return writes the default success confirmation.
	onSubscribe func(dialIndex int, verb, channel string) []byte
	// afterSubscribe runs after the subscribe reply is written; it may write
	// extra frames or close the connection (transport-failure simulation).
	afterSubscribe func(dialIndex int, conn net.Conn, channel string)
}

func newAclRejectFixTCPServer(t *testing.T, onSubscribe func(int, string, string) []byte,
	afterSubscribe func(int, net.Conn, string),
) *aclRejectFixTCPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &aclRejectFixTCPServer{
		t:              t,
		ln:             ln,
		onSubscribe:    onSubscribe,
		afterSubscribe: afterSubscribe,
	}
	go s.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *aclRejectFixTCPServer) addr() string { return s.ln.Addr().String() }

func (s *aclRejectFixTCPServer) dialCount() int { return int(s.conns.Load()) }

func (s *aclRejectFixTCPServer) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		dialIndex := int(s.conns.Add(1))
		go s.handleConn(dialIndex, conn)
	}
}

func (s *aclRejectFixTCPServer) handleConn(dialIndex int, conn net.Conn) {
	defer conn.Close()
	reader := proto.NewReader(conn)
	for {
		args, err := reader.ReadSlice()
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		verb, _ := args[0].(string)
		verb = strings.ToLower(verb)
		switch verb {
		case "hello":
			// Force the pre-HELLO RESP2 fallback, matching the other
			// net.Pipe harnesses; a +OK would fail the HELLO map parser.
			if _, err := io.WriteString(conn, "-ERR unknown command 'hello'\r\n"); err != nil {
				return
			}
		case "subscribe", "psubscribe", "ssubscribe",
			"unsubscribe", "punsubscribe", "sunsubscribe":
			channel, _ := args[1].(string)
			reply := aclRejectFixDefaultReply(verb, channel)
			if s.onSubscribe != nil {
				if overridden := s.onSubscribe(dialIndex, verb, channel); overridden != nil {
					reply = overridden
				}
			}
			if _, err := conn.Write(reply); err != nil {
				return
			}
			if s.afterSubscribe != nil {
				s.afterSubscribe(dialIndex, conn, channel)
			}
		default:
			// Handshake / health commands are acknowledged generically.
			if _, err := io.WriteString(conn, "+OK\r\n"); err != nil {
				return
			}
		}
	}
}

func aclRejectFixDefaultReply(verb, channel string) []byte {
	return fmt.Appendf(nil,
		"*3\r\n$9\r\n%s\r\n$%d\r\n%s\r\n:1\r\n",
		verb, len(channel), channel)
}

func newAclRejectFixClient(t *testing.T, addr string) *Client {
	t.Helper()
	client := NewClient(&Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     time.Second,
		WriteTimeout:    time.Second,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestPubSubACLNPERMClosesChannelRegression verifies the headline fix: an ACL
// NOPERM reply to SUBSCRIBE is reconciled by the exclusive Receive reader, the
// rejected channel is evicted from the registration table, and the Channel
// pump closes its output channel instead of retrying forever.
func TestPubSubACLNPERMClosesChannelRegression(t *testing.T) {
	server := newAclRejectFixTCPServer(t,
		func(_ int, _ string, channel string) []byte {
			if channel == "denied-ch" {
				return []byte("-NOPERM No permissions to access a channel\r\n")
			}
			return nil
		},
		nil,
	)
	client := newAclRejectFixClient(t, server.addr())
	ps := client.pubSub()
	t.Cleanup(func() { _ = ps.Close() })

	ch := ps.Channel()

	ctx := context.Background()
	if err := ps.Subscribe(ctx, "allowed-ch"); err != nil {
		t.Fatalf("Subscribe(allowed-ch): %v", err)
	}
	if err := ps.Subscribe(ctx, "denied-ch"); err != nil {
		t.Fatalf("Subscribe(denied-ch): %v", err)
	}

	select {
	case msg, ok := <-ch:
		if ok {
			t.Fatalf("expected Channel to close after NOPERM, got message %#v", msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Channel did not close after ACL NOPERM (read loop spinning?)")
	}

	if permErr := ps.PermanentErr(); !IsPermissionError(permErr) {
		t.Fatalf("PermanentErr = %v, want a NOPERM permission error", permErr)
	}

	ps.mu.Lock()
	_, deniedPresent := ps.channels["denied-ch"]
	_, allowedPresent := ps.channels["allowed-ch"]
	ps.mu.Unlock()
	if deniedPresent {
		t.Error("rejected channel must be evicted from the registration map")
	}
	if !allowedPresent {
		t.Error("confirmed allowed channel must remain registered")
	}
}

// TestPubSubReceiveNOPERMReconcilesRegistryRegression verifies the low-level
// Receive path owns the receipt: ReceiveTimeout surfaces the typed NOPERM and
// ledger reconciliation removes the channel even though _subscribe only
// writes.
func TestPubSubReceiveNOPERMReconcilesRegistryRegression(t *testing.T) {
	client := NewClient(&Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = client.Close() })
	ps := client.pubSub()
	t.Cleanup(func() { _ = ps.Close() })

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	t.Cleanup(func() { _ = serverConn.Close() })
	ps.SetNetConn(clientConn)

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		reader := proto.NewReader(serverConn)
		for {
			args, err := reader.ReadSlice()
			if err != nil {
				return
			}
			if len(args) > 0 {
				if verb, _ := args[0].(string); strings.EqualFold(verb, "subscribe") {
					_, _ = io.WriteString(serverConn,
						"-NOPERM No permissions to access a channel\r\n")
				}
			}
		}
	}()

	if err := ps.Subscribe(context.Background(), "bad-ch"); err != nil {
		t.Fatalf("Subscribe write: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := ps.ReceiveTimeout(ctx, time.Second)
	if !IsPermissionError(err) {
		t.Fatalf("ReceiveTimeout err = %v, want NOPERM permission error", err)
	}
	if !IsPermissionError(ps.PermanentErr()) {
		t.Fatalf("PermanentErr = %v, want NOPERM permission error", ps.PermanentErr())
	}

	ps.mu.Lock()
	_, present := ps.channels["bad-ch"]
	ps.mu.Unlock()
	if present {
		t.Fatal("rejected channel must not remain in the registration map")
	}

	if err := ps.Close(); err != nil && !errors.Is(err, pool.ErrClosed) {
		t.Fatalf("ps.Close: %v", err)
	}
	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("scripted server did not stop after PubSub.Close")
	}
}

// TestPubSubACLRejectedChannelExcludedFromNewConnListRegression verifies the
// replay/routing list built by PubSub.conn (the c.channels keys plus the
// newChannels splice) no longer carries a rejected channel after
// reconciliation.
func TestPubSubACLRejectedChannelExcludedFromNewConnListRegression(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	cn := pool.NewConn(clientConn)

	stubErr := errors.New("stub: newConn stops after capturing channels")
	var captured []string
	ps := &PubSub{
		opt:      &Options{Addr: "stub:6379"},
		channels: map[string]struct{}{"allowed-ch": {}, "denied-ch": {}},
		newConn: func(_ context.Context, _ string, channels []string, _ ...func(*pool.Conn)) (*pool.Conn, error) {
			captured = append([]string(nil), channels...)
			return nil, stubErr
		},
		closeConn: func(*pool.Conn) error { return nil },
	}
	ps.init()
	t.Cleanup(func() { _ = ps.Close() })

	ps.mu.Lock()
	ps.appendSubBatchLocked(cn, "subscribe", []string{"denied-ch"})
	ps.mu.Unlock()

	ps.settleSubReadError(cn, proto.NewPermissionError("NOPERM No permissions to access a channel"))
	if !IsPermissionError(ps.PermanentErr()) {
		t.Fatalf("PermanentErr = %v, want permission error", ps.PermanentErr())
	}

	ps.mu.Lock()
	_, err := ps.conn(context.Background(), nil)
	ps.mu.Unlock()
	if !errors.Is(err, stubErr) {
		t.Fatalf("conn err = %v, want stub error", err)
	}

	if !slices.Contains(captured, "allowed-ch") {
		t.Errorf("newConn channel list %v must contain confirmed %q", captured, "allowed-ch")
	}
	if slices.Contains(captured, "denied-ch") {
		t.Errorf("newConn channel list %v must not replay rejected %q", captured, "denied-ch")
	}
}

// TestPubSubTransportErrorReconnectsAndDeliversRegression verifies the other
// half of the permanent/transport split: a transport failure (connection
// dropped right after the subscribe ack) triggers reconnect + replay, the
// Channel stays open and messages keep flowing. A transient drop must never
// be recorded as a permanent rejection.
func TestPubSubTransportErrorReconnectsAndDeliversRegression(t *testing.T) {
	server := newAclRejectFixTCPServer(t, nil,
		func(dialIndex int, conn net.Conn, channel string) {
			switch dialIndex {
			case 1:
				// First generation dies after the subscribe ack.
				_ = conn.Close()
			case 2:
				// Second generation delivers one message shortly after ack.
				time.Sleep(50 * time.Millisecond)
				msg := fmt.Appendf(nil,
					"*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$2\r\nhi\r\n",
					len(channel), channel)
				_, _ = conn.Write(msg)
			}
		},
	)
	client := newAclRejectFixClient(t, server.addr())
	ps := client.pubSub()
	t.Cleanup(func() { _ = ps.Close() })

	ch := ps.Channel()

	if err := ps.Subscribe(context.Background(), "heal-ch"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	select {
	case msg, ok := <-ch:
		if !ok {
			t.Fatal("Channel closed after a transport error; self-healing subscription was killed")
		}
		if msg.Channel != "heal-ch" || msg.Payload != "hi" {
			t.Fatalf("unexpected message after reconnect: %#v", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no message delivered after transport reconnect")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && server.dialCount() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := server.dialCount(); got < 2 {
		t.Fatalf("expected reconnect dial (>=2), got %d", got)
	}

	select {
	case _, ok := <-ch:
		if !ok {
			t.Fatal("Channel unexpectedly closed after recovered transport")
		}
	default:
	}

	if permErr := ps.PermanentErr(); permErr != nil {
		t.Fatalf("transport failure must not be recorded as permanent: %v", permErr)
	}
}
