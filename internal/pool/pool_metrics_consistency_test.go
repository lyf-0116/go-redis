package pool

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// blockingDialer holds every MinIdleConns prewarm dial until its release fires,
// leaving a reservation in flight (a slot tracked by idleReservations but with
// no conn in the idle slice yet).
type blockingDialer struct {
	once    sync.Once
	release chan struct{}
}

func newBlockingDialer() *blockingDialer {
	return &blockingDialer{release: make(chan struct{})}
}

func (d *blockingDialer) close() { d.once.Do(func() { close(d.release) }) }

func (d *blockingDialer) dial(context.Context) (net.Conn, error) {
	<-d.release
	c, s := net.Pipe()
	_ = s.Close()
	return c, nil
}

// Stats().IdleConns, IdleLen() and the real idle slice length must be the same
// number at every instant, while an in-flight MinIdleConns dial reservation is
// excluded from all three (it is not an open connection).
func TestIdleCountThreeViewsAgreeAcrossReservation(t *testing.T) {
	d := newBlockingDialer()
	p := NewConnPool(&Options{
		Dialer:             d.dial,
		PoolSize:           4,
		MinIdleConns:       2,
		MaxConcurrentDials: 2,
		PoolTimeout:        time.Second,
	})
	t.Cleanup(func() {
		d.close()
		_ = p.Close()
	})

	deadline := time.Now().Add(2 * time.Second)
	for p.idleReservations.Load() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("reservations = %d, want 2", p.idleReservations.Load())
		}
		time.Sleep(time.Millisecond)
	}

	// With two dials still in flight nothing is open: all three views read 0.
	if got := p.Stats().IdleConns; got != 0 {
		t.Fatalf("Stats IdleConns = %d, want 0 during reservation", got)
	}
	if got := p.IdleLen(); got != 0 {
		t.Fatalf("IdleLen = %d, want 0 during reservation", got)
	}
	p.connsMu.Lock()
	if got := len(p.idleConns); got != 0 {
		t.Fatalf("len(idleConns) = %d, want 0 during reservation", got)
	}
	p.connsMu.Unlock()

	// Let the prewarm dials finish: the reservations become real idle conns.
	d.close()
	deadline = time.Now().Add(2 * time.Second)
	for p.IdleLen() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("IdleLen never reached 2, got %d", p.IdleLen())
		}
		time.Sleep(time.Millisecond)
	}

	if got := p.Stats().IdleConns; got != 2 {
		t.Fatalf("Stats IdleConns = %d, want 2", got)
	}
	if p.idleReservations.Load() != 0 {
		t.Fatalf("reservations = %d, want 0 after dials landed", p.idleReservations.Load())
	}
	p.connsMu.Lock()
	sliceLen := len(p.idleConns)
	p.connsMu.Unlock()
	if sliceLen != 2 {
		t.Fatalf("len(idleConns) = %d, want 2", sliceLen)
	}
}

// Under heavy Get/Put churn with a fast reaper, the atomic idle counter must
// never drift from the slice length or go negative: the panel and the real
// idle length stay equal and the counter cannot underflow. The three views are
// compared inside one locked snapshot so concurrent churn cannot move the
// counter between two independent reads.
func TestIdleCounterNeverNegativeAndMatchesSlice(t *testing.T) {
	p := reaperPool(t, Options{
		ConnMaxLifetime:             2 * time.Millisecond,
		ConnMaxLifetimeJitter:       time.Millisecond,
		ConnMaxLifetimeReapInterval: 200 * time.Microsecond,
		MinIdleConns:                2,
	})
	ctx := context.Background()
	stop := time.Now().Add(400 * time.Millisecond)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				cn, err := p.Get(ctx)
				if err != nil {
					t.Errorf("Get: %v", err)
					return
				}
				cn.GetStateMachine().Transition(StateInUse)
				p.Put(ctx, cn)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for time.Now().Before(stop) {
			if n := p.idleConnsLen.Load(); n < 0 {
				t.Errorf("idleConnsLen went negative: %d", n)
				return
			}
			// One locked snapshot: Stats idle atom and the slice length.
			p.connsMu.Lock()
			atom := p.idleConnsLen.Load()
			sliceLen := int32(len(p.idleConns))
			p.connsMu.Unlock()
			if atom != sliceLen {
				t.Errorf("idleConnsLen=%d != len(idleConns)=%d", atom, sliceLen)
				return
			}
		}
	}()
	wg.Wait()

	if n := p.idleConnsLen.Load(); n < 0 {
		t.Fatalf("idleConnsLen negative: %d", n)
	}
}

// StaleConns must count only conns the lifetime reaper actually closed for
// being expired. Idle-pool-full eviction goes through the generic removal path
// and must not move the counter.
func TestStaleConnsOnlyCountsReaperCloses(t *testing.T) {
	p := reaperPool(t, Options{ConnMaxLifetime: time.Hour, MaxIdleConns: 1})
	ctx := context.Background()

	cn1, err := p.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cn1.GetStateMachine().Transition(StateInUse)
	cn2, err := p.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cn2.GetStateMachine().Transition(StateInUse)
	p.Put(ctx, cn1)
	p.Put(ctx, cn2) // evicts cn1 because the idle pool holds one

	if got := p.Stats().StaleConns; got != 0 {
		t.Fatalf("StaleConns after eviction = %d, want 0", got)
	}

	p.connsMu.Lock()
	var idle *Conn
	if len(p.idleConns) > 0 {
		idle = p.idleConns[0]
	}
	p.connsMu.Unlock()
	if idle == nil {
		t.Fatal("expected one idle conn after eviction")
	}
	idle.expiresAt = time.Now().Add(-time.Second)
	if n := p.reapExpiredIdle(ctx); n != 1 {
		t.Fatalf("reaper closed %d, want 1", n)
	}
	if got := p.Stats().StaleConns; got != 1 {
		t.Fatalf("StaleConns after reap = %d, want 1", got)
	}
}

// RecordUnusable backs Stats().Unusable: a conn that connected but could not be
// made usable increments it, so the metric is no longer pinned to zero through
// handshake failures.
func TestUnusableCounterIncrements(t *testing.T) {
	p := reaperPool(t, Options{ConnMaxLifetime: time.Hour})
	if got := p.Stats().Unusable; got != 0 {
		t.Fatalf("Unusable start = %d, want 0", got)
	}
	p.RecordUnusable()
	p.RecordUnusable()
	if got := p.Stats().Unusable; got != 2 {
		t.Fatalf("Unusable = %d, want 2", got)
	}
}

// Closing the pool while MinIdleConns dials are reserved must reset both the
// idle atom and the reservation counter, so no phantom idle count survives.
func TestCloseResetsIdleAtomAndReservations(t *testing.T) {
	d := newBlockingDialer()
	p := NewConnPool(&Options{
		Dialer:             d.dial,
		PoolSize:           4,
		MinIdleConns:       2,
		MaxConcurrentDials: 2,
		PoolTimeout:        time.Second,
	})
	deadline := time.Now().Add(2 * time.Second)
	for p.idleReservations.Load() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("reservations = %d, want 2", p.idleReservations.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d.close()
	if got := p.idleConnsLen.Load(); got != 0 {
		t.Fatalf("idleConnsLen after Close = %d, want 0", got)
	}
	if got := p.idleReservations.Load(); got != 0 {
		t.Fatalf("idleReservations after Close = %d, want 0", got)
	}
	if got := p.Stats().IdleConns; got != 0 {
		t.Fatalf("Stats IdleConns after Close = %d, want 0", got)
	}
}
