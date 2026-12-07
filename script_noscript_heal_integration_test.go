package redis_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/internal/hashtag"
)

func healTestRedisAddr() string {
	if p := os.Getenv("REDIS_PORT"); p != "" {
		return ":" + p
	}
	return ":6379"
}

// healTestClusterAddrs mirrors the project's local six-node cluster
// (16600-16605); REDIS_CLUSTER_ADDRS overrides it for CI images.
func healTestClusterAddrs() []string {
	if raw := os.Getenv("REDIS_CLUSTER_ADDRS"); raw != "" {
		out := []string{}
		for _, addr := range strings.Split(raw, ",") {
			if addr = strings.TrimSpace(addr); addr != "" {
				out = append(out, addr)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return []string{":16600", ":16601", ":16602"}
}

// roundTripHook counts the commands that actually leave the process: every
// ProcessHook invocation is one server round trip for a solo command, and a
// ProcessPipelineHook invocation is one round trip carrying the whole batch.
type roundTripHook struct {
	mu           sync.Mutex
	commands     map[string]int
	pipelineHits int
}

func newRoundTripHook() *roundTripHook {
	return &roundTripHook{commands: make(map[string]int)}
}

func (h *roundTripHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *roundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.commands[cmd.Name()]++
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *roundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		h.pipelineHits++
		for _, cmd := range cmds {
			h.commands[cmd.Name()]++
		}
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

func (h *roundTripHook) count(name string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.commands[name]
}

func (h *roundTripHook) pipelines() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pipelineHits
}

func newHealTestClient(t *testing.T) (*redis.Client, *roundTripHook) {
	t.Helper()
	opt := &redis.Options{
		Addr:         healTestRedisAddr(),
		PoolSize:     1,
		MinIdleConns: 1,
	}
	client := redis.NewClient(opt)
	if err := client.Ping(context.Background()).Err(); err != nil {
		_ = client.Close()
		t.Skipf("no redis on %s: %v", opt.Addr, err)
	}
	hook := newRoundTripHook()
	client.AddHook(hook)
	t.Cleanup(func() { _ = client.Close() })
	return client, hook
}

// TestScriptRun_HealsColdCacheToOneDigestCall reproduces the scale-out
// incident: the script digest is missing server-side (new shard, failover or
// SCRIPT FLUSH). The first Run self-heals with SCRIPT LOAD + EVALSHA instead
// of a full-source EVAL, and every later Run is a single EVALSHA round trip.
func TestScriptRun_HealsColdCacheToOneDigestCall(t *testing.T) {
	ctx := context.Background()
	client, trips := newHealTestClient(t)

	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("script flush: %v", err)
	}

	script := redis.NewScript(`return redis.call('INCR', KEYS[1])`)
	key := "heal:counter"
	_ = client.Del(ctx, key).Err()

	first, err := script.Run(ctx, client, []string{key}).Result()
	if err != nil {
		t.Fatalf("first Run on a cold cache: %v", err)
	}
	if first != int64(1) {
		t.Fatalf("first Run = %v, want 1", first)
	}
	if got := trips.count("eval"); got != 0 {
		t.Fatalf("cold-cache Run sent %d EVAL (full source); want SCRIPT LOAD + EVALSHA only", got)
	}
	if got := trips.count("evalsha"); got != 2 {
		t.Fatalf("cold-cache Run sent %d EVALSHA, want 2 (failed attempt + healed retry)", got)
	}
	if got := trips.count("script"); got == 0 {
		t.Fatal("cold-cache Run never issued a SCRIPT LOAD to heal the shard")
	}

	// The healed shard now serves every call in one digest-sized round trip.
	for i := 0; i < 5; i++ {
		if _, err := script.Run(ctx, client, []string{key}).Result(); err != nil {
			t.Fatalf("steady-state Run %d: %v", i, err)
		}
	}
	if got := trips.count("evalsha"); got != 7 {
		t.Fatalf("steady state sent %d EVALSHA total, want 7", got)
	}
	loadsAfterHeal := trips.count("script")
	if got := trips.count("eval"); got != 0 {
		t.Fatalf("steady state sent %d EVAL, want 0", got)
	}
	for i := 0; i < 3; i++ {
		if _, err := script.Run(ctx, client, []string{key}).Result(); err != nil {
			t.Fatalf("post-heal Run %d: %v", i, err)
		}
	}
	if got := trips.count("script"); got != loadsAfterHeal {
		t.Fatalf("steady state reloaded the script: %d loads after heal, now %d", loadsAfterHeal, got)
	}
}

// TestScriptRun_RehealsAfterEveryFlush pins durability across repeated cache
// losses (the "manual reload only helps until the next failover" complaint):
// each cold-cache event heals on its own, with no error reaching the caller.
func TestScriptRun_RehealsAfterEveryFlush(t *testing.T) {
	ctx := context.Background()
	client, trips := newHealTestClient(t)

	script := redis.NewScript(`return 'healable'`)
	for cycle := 0; cycle < 3; cycle++ {
		if err := client.ScriptFlush(ctx).Err(); err != nil {
			t.Fatalf("flush %d: %v", cycle, err)
		}
		loadsBefore := trips.count("script")
		val, err := script.Run(ctx, client, nil).Result()
		if err != nil {
			t.Fatalf("Run after flush %d surfaced an error: %v", cycle, err)
		}
		if val != "healable" {
			t.Fatalf("Run after flush %d = %v, want healable", cycle, val)
		}
		if trips.count("script") <= loadsBefore {
			t.Fatalf("flush cycle %d did not trigger a healing SCRIPT LOAD", cycle)
		}
	}
	if got := trips.count("eval"); got != 0 {
		t.Fatalf("expected no source EVAL across flush cycles, got %d", got)
	}
}

// TestScriptRun_PipelineStaysOneRoundTrip guards the batching contract: the
// self-healing logic must not synchronously drain a deferred pipeline. With
// the script warmed, a batch of writes plus an EVALSHA flushes as a single
// pipeline round trip, and a cold-cache pipeline does not block inside Run:
// the NOSCRIPT surfaces only at Exec, where the caller can retry.
func TestScriptRun_PipelineStaysOneRoundTrip(t *testing.T) {
	ctx := context.Background()
	client, trips := newHealTestClient(t)

	script := redis.NewScript(`return redis.call('SET', KEYS[1], ARGV[1])`)
	key := "heal:pipelined"
	// Establish the pooled connection before counting so handshakes
	// (HELLO/CLIENT SETINFO) do not look like extra pipeline round trips.
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("warm connection: %v", err)
	}
	if err := script.Load(ctx, client).Err(); err != nil {
		t.Fatalf("warm script: %v", err)
	}
	if _, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Ping(ctx)
		return nil
	}); err != nil {
		t.Fatalf("warm pipeline connection: %v", err)
	}
	trips.commands = make(map[string]int)
	trips.pipelineHits = 0

	_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Set(ctx, key+"-a", "1", 0)
		pipe.Set(ctx, key+"-b", "2", 0)
		script.Run(ctx, pipe, []string{key}, "3")
		pipe.Set(ctx, key+"-c", "4", 0)
		return nil
	})
	if err != nil {
		t.Fatalf("pipelined Run: %v", err)
	}
	if got := trips.pipelines(); got != 1 {
		t.Fatalf("batch flushed in %d pipeline round trips, want 1", got)
	}
	if got := client.Get(ctx, key).Val(); got != "3" {
		t.Fatalf("scripted SET = %q, want 3", got)
	}

	// Cold cache inside a pipeline: Run returns immediately with a buffered
	// EVALSHA rather than performing inline reloads, so the batch still goes
	// out in one round trip; its NOSCRIPT is readable only after Exec.
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	trips.commands = make(map[string]int)
	trips.pipelineHits = 0
	var scripted redis.Cmder
	_, err = client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		scripted = script.Run(ctx, pipe, []string{key}, "5")
		pipe.Set(ctx, key+"-d", "6", 0)
		return nil
	})
	if err == nil {
		t.Fatal("cold-cache pipeline expected a NOSCRIPT error at Exec, got nil")
	}
	if !isNoScript(scripted.Err()) {
		t.Fatalf("buffered script cmd err = %v, want NOSCRIPT", scripted.Err())
	}
	if got := trips.pipelines(); got != 1 {
		t.Fatalf("cold-cache batch flushed in %d round trips, want 1", got)
	}

	// The documented recovery: retry the whole batch once the cache is healed.
	if err := script.Load(ctx, client).Err(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	_, err = client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		script.Run(ctx, pipe, []string{key}, "7")
		return nil
	})
	if err != nil {
		t.Fatalf("retried pipeline: %v", err)
	}
	if got := client.Get(ctx, key).Val(); got != "7" {
		t.Fatalf("scripted SET after retry = %q, want 7", got)
	}
}

func isNoScript(err error) bool {
	return err != nil && (err == redis.ErrNoScript || redis.HasErrorPrefix(err, "NOSCRIPT"))
}

// TestScriptRun_HealsOnClusterShard exercises the production topology: flush
// the script only on the master owning the key (a newly added shard that never
// received the startup SCRIPT LOAD), then confirm Run heals that shard and
// returns to one EVALSHA per call without touching EVAL.
func TestScriptRun_HealsOnClusterShard(t *testing.T) {
	ctx := context.Background()
	opt := &redis.ClusterOptions{
		Addrs:       healTestClusterAddrs(),
		DialTimeout: 10 * time.Second,
	}
	cluster := redis.NewClusterClient(opt)
	if err := cluster.Ping(ctx).Err(); err != nil {
		_ = cluster.Close()
		t.Skipf("no redis cluster: %v", err)
	}
	t.Cleanup(func() { _ = cluster.Close() })

	hook := newRoundTripHook()
	cluster.AddHook(hook)

	script := redis.NewScript(`return redis.call('INCR', KEYS[1])`)
	key := "{heal}:counter"
	_ = cluster.Del(ctx, key).Err()

	// Warm every shard the way the service does at startup.
	if err := script.Load(ctx, cluster).Err(); err != nil {
		t.Fatalf("initial load: %v", err)
	}

	// Find the master serving the key's slot and flush only that shard's
	// script cache, the exact state a scale-out leaves behind.
	slot := hashtag.Slot(hashtag.Key(key))
	ranges, err := cluster.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatalf("cluster slots: %v", err)
	}
	var ownerAddr string
	for _, slotRange := range ranges {
		if slot >= slotRange.Start && slot <= slotRange.End && len(slotRange.Nodes) > 0 {
			ownerAddr = slotRange.Nodes[0].Addr
			break
		}
	}
	if ownerAddr == "" {
		t.Fatalf("no master claims slot %d", slot)
	}
	owner := redis.NewClient(&redis.Options{Addr: ownerAddr})
	t.Cleanup(func() { _ = owner.Close() })
	if err := owner.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("flush owner shard %s: %v", ownerAddr, err)
	}

	loadsBeforeRun := hook.count("script")
	evalShaBeforeRun := hook.count("evalsha")
	first, err := script.Run(ctx, cluster, []string{key}).Result()
	if err != nil {
		t.Fatalf("Run on a cold cluster shard: %v", err)
	}
	if first != int64(1) {
		t.Fatalf("first Run = %v, want 1", first)
	}
	if got := hook.count("eval"); got != 0 {
		t.Fatalf("cluster healing sent %d EVAL, want 0", got)
	}
	if got := hook.count("evalsha") - evalShaBeforeRun; got != 2 {
		t.Fatalf("cluster healing sent %d EVALSHA, want 2 (attempt + retry); all: %v", got, hook.commands)
	}
	if got := hook.count("script") - loadsBeforeRun; got != 1 {
		t.Fatalf("cluster healing sent %d SCRIPT LOAD, want 1; all commands: %v", got, hook.commands)
	}

	// The healing load must land on the cold owner shard itself, not as a
	// cluster-wide fan-out: the owner now holds the digest.
	exists, err := owner.ScriptExists(ctx, script.Hash()).Result()
	if err != nil {
		t.Fatalf("check owner script cache: %v", err)
	}
	if len(exists) != 1 || !exists[0] {
		t.Fatal("owner shard still misses the script after Run")
	}

	before := hook.count("evalsha")
	if _, err := script.Run(ctx, cluster, []string{key}).Result(); err != nil {
		t.Fatalf("steady-state cluster Run: %v", err)
	}
	if got := hook.count("evalsha") - before; got != 1 {
		t.Fatalf("steady-state cluster Run cost %d EVALSHA, want 1", got)
	}
}

// TestScriptRun_HealsAfterFailover reproduces the "a manual SCRIPT LOAD only
// helps until the next failover" complaint: flush the script on the replica,
// promote it to master, then confirm Run transparently heals the new master
// with no error reaching the caller and no source EVAL.
func TestScriptRun_HealsAfterFailover(t *testing.T) {
	ctx := context.Background()
	opt := &redis.ClusterOptions{
		Addrs:       healTestClusterAddrs(),
		DialTimeout: 10 * time.Second,
	}
	cluster := redis.NewClusterClient(opt)
	if err := cluster.Ping(ctx).Err(); err != nil {
		_ = cluster.Close()
		t.Skipf("no redis cluster: %v", err)
	}
	t.Cleanup(func() { _ = cluster.Close() })

	hook := newRoundTripHook()
	cluster.AddHook(hook)

	script := redis.NewScript(`return redis.call('INCR', KEYS[1])`)
	key := "{heal}:failover"
	_ = cluster.Del(ctx, key).Err()
	if err := script.Load(ctx, cluster).Err(); err != nil {
		t.Fatalf("initial load: %v", err)
	}

	// Resolve the master serving the key's slot and its attached replica via
	// CLUSTER SLOTS, instead of hardcoding ports.
	slot := hashtag.Slot(hashtag.Key(key))
	ranges, err := cluster.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatalf("cluster slots: %v", err)
	}
	var masterAddr, replicaAddr string
	for _, slotRange := range ranges {
		if slot >= slotRange.Start && slot <= slotRange.End {
			if len(slotRange.Nodes) > 0 {
				masterAddr = slotRange.Nodes[0].Addr
			}
			if len(slotRange.Nodes) > 1 {
				replicaAddr = slotRange.Nodes[1].Addr
			}
			break
		}
	}
	if masterAddr == "" || replicaAddr == "" {
		t.Skipf("slot %d has no master/replica pair available", slot)
	}
	master0 := redis.NewClient(&redis.Options{Addr: masterAddr})
	replica0 := redis.NewClient(&redis.Options{Addr: replicaAddr})
	t.Cleanup(func() {
		_ = master0.Close()
		_ = replica0.Close()
	})

	// Drop the script on the replica and promote it. The promoted instance
	// becomes a master whose script cache never held the digest.
	if err := replica0.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("flush replica: %v", err)
	}
	if err := replica0.ClusterFailover(ctx).Err(); err != nil {
		t.Fatalf("failover: %v", err)
	}

	// Wait until the replica has taken over as master.
	deadline := time.Now().Add(15 * time.Second)
	var promoted bool
	for time.Now().Before(deadline) {
		role, err := replica0.Role(ctx).Result()
		if err == nil && role.Role == "master" {
			promoted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !promoted {
		t.Fatal("replica did not promote to master in time")
	}

	// Force a topology refresh so the client routes to the new master.
	cluster.ReloadState(ctx)

	loadsBefore := hook.count("script")
	val, err := script.Run(ctx, cluster, []string{key}).Result()
	if err != nil {
		t.Fatalf("Run after failover surfaced: %v", err)
	}
	if val != int64(1) {
		t.Fatalf("post-failover Run = %v, want 1", val)
	}
	if got := hook.count("eval"); got != 0 {
		t.Fatalf("post-failover healing sent %d EVAL, want 0", got)
	}
	if got := hook.count("script") - loadsBefore; got != 1 {
		t.Fatalf("post-failover healing sent %d SCRIPT LOAD, want 1; all: %v", got, hook.commands)
	}

	// Return the cluster to its original layout so later test runs start clean.
	if err := master0.ClusterFailover(ctx).Err(); err != nil {
		t.Logf("restore failover: %v", err)
	}
}

// TestScriptRun_OnAutoPipelineHealsColdCache verifies the autopipeline face:
// a lone caller flushes immediately, so Run completes synchronously and
// self-heals a cold cache with SCRIPT LOAD + EVALSHA, never a source EVAL.
// The non-blocking deferral contract itself is pinned separately by
// TestEvalDoesNotAwaitOnAsyncFace.
func TestScriptRun_OnAutoPipelineHealsColdCache(t *testing.T) {
	ctx := context.Background()
	client, trips := newHealTestClient(t)

	ap, err := client.AsyncAutoPipeline()
	if err != nil {
		t.Skipf("autopipeline unavailable: %v", err)
	}
	t.Cleanup(func() { _ = ap.Close() })

	script := redis.NewScript(`return redis.call('INCR', KEYS[1])`)
	key := "heal:autopipeline"
	_ = client.Del(ctx, key).Err()
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	loadsBefore := trips.count("script")
	if v, err := script.Run(ctx, ap, []string{key}).Result(); err != nil {
		t.Fatalf("autopipeline Run on cold cache: %v", err)
	} else if v != int64(1) {
		t.Fatalf("autopipeline Run = %v, want 1", v)
	}
	if got := trips.count("script") - loadsBefore; got != 1 {
		t.Fatalf("healing sent %d SCRIPT LOAD, want 1; all: %v", got, trips.commands)
	}
	if got := trips.count("eval"); got != 0 {
		t.Fatalf("healing sent %d EVAL, want 0", got)
	}

	if v, err := script.Run(ctx, ap, []string{key}).Result(); err != nil {
		t.Fatalf("autopipeline Run after heal: %v", err)
	} else if v == nil {
		t.Fatal("autopipeline Run returned nil value")
	}
}

// TestScriptRun_ConcurrentColdCacheHealsOnceEachCallerSucceeds exercises the
// thundering-herd case from the incident: many callers hit a cold cache at the
// same instant. Every call must succeed and none may fall back to EVAL.
func TestScriptRun_ConcurrentColdCacheHealsOnceEachCallerSucceeds(t *testing.T) {
	ctx := context.Background()
	client, trips := newHealTestClient(t)

	script := redis.NewScript(`return redis.call('INCR', KEYS[1])`)
	key := "heal:concurrent"
	_ = client.Del(ctx, key).Err()
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	const callers = 32
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			_, err := script.Run(ctx, client, []string{key}).Result()
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Run: %v", err)
		}
	}

	if got := client.Get(ctx, key).Val(); got != "32" {
		t.Fatalf("counter = %q, want 32 (every caller's decrement applied once)", got)
	}
	if got := trips.count("eval"); got != 0 {
		t.Fatalf("concurrent healing sent %d EVAL, want 0 (digest path only)", got)
	}
	if got := trips.count("evalsha"); got < callers {
		t.Fatalf("concurrent run sent %d EVALSHA, want at least %d", got, callers)
	}
}
