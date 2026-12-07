package redis

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9/internal/proto"
)

// fakeScripter simulates enough of Scripter for unit testing Script behavior.
// It records which redis commands were invoked and can simulate NOSCRIPT.
type fakeScripter struct {
	mu sync.Mutex

	// call counters
	scriptLoadCalls int
	evalCalls       int
	evalShaCalls    int
	evalROCalls     int
	evalShaROCalls  int

	// behavior controls
	hashToReturn string

	// digests the script helper actually sent with EVALSHA/EVALSHA_RO
	lastEvalShaSHA   string
	lastEvalShaROSHA string

	// If set, the first EvalSha/EvalShaRO returns a NOSCRIPT error.
	failFirstEvalShaWithNoScr   bool
	failFirstEvalShaROWithNoScr bool

	// failEvalShaWithNoScr makes every EvalSha answer NOSCRIPT until it is
	// cleared (mirrors a shard whose script cache stays cold).
	failEvalShaWithNoScr   bool
	failEvalShaROWithNoScr bool

	// scriptLoadErr, when set, makes ScriptLoad fail; Run must then keep
	// progress with the EVAL fallback.
	scriptLoadErr error

	// queuedLoad makes ScriptLoad answer with an empty digest, as a buffered
	// pipeline command does before Exec.
	queuedLoad bool
}

func (f *fakeScripter) ScriptLoad(ctx context.Context, script string) *StringCmd {
	f.mu.Lock()
	f.scriptLoadCalls++
	loadErr := f.scriptLoadErr
	queued := f.queuedLoad
	f.mu.Unlock()

	cmd := NewStringCmd(ctx)
	if loadErr != nil {
		cmd.SetErr(loadErr)
		return cmd
	}
	if queued {
		return cmd
	}
	cmd.SetVal(f.hashToReturn)
	return cmd
}

func (f *fakeScripter) ScriptExists(ctx context.Context, hashes ...string) *BoolSliceCmd {
	cmd := NewBoolSliceCmd(ctx)
	vals := make([]bool, len(hashes))
	for i := range vals {
		vals[i] = true
	}
	cmd.SetVal(vals)
	return cmd
}

func (f *fakeScripter) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *Cmd {
	f.mu.Lock()
	f.evalCalls++
	f.mu.Unlock()

	cmd := NewCmd(ctx)
	cmd.SetErr(nil)
	return cmd
}

func (f *fakeScripter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) *Cmd {
	f.mu.Lock()
	f.evalShaCalls++
	f.lastEvalShaSHA = sha1
	callNum := f.evalShaCalls
	fail := (f.failFirstEvalShaWithNoScr && callNum == 1) || f.failEvalShaWithNoScr
	f.mu.Unlock()

	cmd := NewCmd(ctx)
	if fail {
		// Use RedisError so go-redis NOSCRIPT detection triggers.
		cmd.SetErr(proto.RedisError("NOSCRIPT No matching script. Please use EVAL."))
		return cmd
	}
	cmd.SetErr(nil)
	return cmd
}

func (f *fakeScripter) EvalRO(ctx context.Context, script string, keys []string, args ...interface{}) *Cmd {
	f.mu.Lock()
	f.evalROCalls++
	f.mu.Unlock()

	cmd := NewCmd(ctx)
	cmd.SetErr(nil)
	return cmd
}

func (f *fakeScripter) EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...interface{}) *Cmd {
	f.mu.Lock()
	f.evalShaROCalls++
	f.lastEvalShaROSHA = sha1
	callNum := f.evalShaROCalls
	fail := (f.failFirstEvalShaROWithNoScr && callNum == 1) || f.failEvalShaROWithNoScr
	f.mu.Unlock()

	cmd := NewCmd(ctx)
	if fail {
		cmd.SetErr(proto.RedisError("NOSCRIPT No matching script. Please use EVAL."))
		return cmd
	}
	cmd.SetErr(nil)
	return cmd
}

func TestNewScriptServerSHA_Run_UsesScriptLoadAndEvalSha_NoEval(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: strings.Repeat("a", 40)}

	s := NewScriptServerSHA("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}

	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call, got %d", c.scriptLoadCalls)
	}
	if c.evalShaCalls != 1 {
		t.Fatalf("expected EvalSha 1 call, got %d", c.evalShaCalls)
	}
	if c.evalCalls != 0 {
		t.Fatalf("expected Eval 0 calls, got %d", c.evalCalls)
	}
}

func TestNewScriptServerSHA_Run_RetriesOnNoScript_NoEvalFallback(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{
		hashToReturn:              strings.Repeat("b", 40),
		failFirstEvalShaWithNoScr: true,
	}

	s := NewScriptServerSHA("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}

	// Expected:
	// - ScriptLoad once (hash cached in Script)
	// - EvalSha twice (first NOSCRIPT, second retry)
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call (hash cached), got %d", c.scriptLoadCalls)
	}
	if c.evalShaCalls != 2 {
		t.Fatalf("expected EvalSha 2 calls (retry), got %d", c.evalShaCalls)
	}
	// Critical: serverSHA path should NOT fallback to Eval
	if c.evalCalls != 0 {
		t.Fatalf("expected Eval 0 calls, got %d", c.evalCalls)
	}
}

func TestNewScriptServerSHA_RunRO_UsesScriptLoadAndEvalShaRO_NoEvalRO(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: strings.Repeat("c", 40)}

	s := NewScriptServerSHA("return 1")
	if err := s.RunRO(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("RunRO() err: %v", err)
	}

	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call, got %d", c.scriptLoadCalls)
	}
	if c.evalShaROCalls != 1 {
		t.Fatalf("expected EvalShaRO 1 call, got %d", c.evalShaROCalls)
	}
	if c.evalROCalls != 0 {
		t.Fatalf("expected EvalRO 0 calls, got %d", c.evalROCalls)
	}
}

func TestNewScriptServerSHA_RunRO_RetriesOnNoScript_NoEvalROFallback(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{
		hashToReturn:                strings.Repeat("d", 40),
		failFirstEvalShaROWithNoScr: true,
	}

	s := NewScriptServerSHA("return 1")
	if err := s.RunRO(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("RunRO() err: %v", err)
	}

	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call (hash cached), got %d", c.scriptLoadCalls)
	}
	if c.evalShaROCalls != 2 {
		t.Fatalf("expected EvalShaRO 2 calls (retry), got %d", c.evalShaROCalls)
	}
	if c.evalROCalls != 0 {
		t.Fatalf("expected EvalRO 0 calls, got %d", c.evalROCalls)
	}
}

// forgedSHA is a well-formed digest that is not the SHA-1 of any script used here.
const forgedSHA = "0123456789abcdef0123456789abcdef01234567"

func TestScriptLoad_KeepsClientComputedDigest(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: forgedSHA}

	s := NewScript("return 1")
	want := s.Hash()

	err := s.Load(ctx, c).Err()
	if !errors.Is(err, ErrScriptDigestMismatch) {
		t.Fatalf("Load() err = %v, want ErrScriptDigestMismatch", err)
	}
	if got := s.Hash(); got != want {
		t.Fatalf("Hash() = %q after Load, want the locally computed %q", got, want)
	}

	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.lastEvalShaSHA != want {
		t.Fatalf("EVALSHA sent %q, want %q", c.lastEvalShaSHA, want)
	}
}

func TestScriptLoad_KeepsClientComputedDigest_RO(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: forgedSHA}

	s := NewScript("return 2")
	want := s.Hash()
	_ = s.Load(ctx, c)

	if err := s.RunRO(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("RunRO() err: %v", err)
	}
	if c.lastEvalShaROSHA != want {
		t.Fatalf("EVALSHA_RO sent %q, want %q", c.lastEvalShaROSHA, want)
	}
}

func TestScriptLoad_MatchingDigestIsNotAnError(t *testing.T) {
	ctx := context.Background()
	s := NewScript("return 3")
	c := &fakeScripter{hashToReturn: s.Hash()}

	cmd := s.Load(ctx, c)
	if err := cmd.Err(); err != nil {
		t.Fatalf("Load() err: %v", err)
	}
	if cmd.Val() != s.Hash() {
		t.Fatalf("Load() val = %q, want %q", cmd.Val(), s.Hash())
	}
}

func TestScriptLoad_UppercaseDigestIsNotAnError(t *testing.T) {
	ctx := context.Background()
	s := NewScript("return 5")
	want := s.Hash()
	c := &fakeScripter{hashToReturn: strings.ToUpper(want)}

	if err := s.Load(ctx, c).Err(); err != nil {
		t.Fatalf("Load() err: %v", err)
	}
	if got := s.Hash(); got != want {
		t.Fatalf("Hash() = %q after Load, want %q", got, want)
	}
}

func TestScriptLoad_EmptyDigestIsNotAnError(t *testing.T) {
	// A pipelined SCRIPT LOAD has no value until Exec; Load must not flag it.
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: ""}

	s := NewScript("return 4")
	want := s.Hash()

	if err := s.Load(ctx, c).Err(); err != nil {
		t.Fatalf("Load() err: %v", err)
	}
	if got := s.Hash(); got != want {
		t.Fatalf("Hash() = %q after Load, want %q", got, want)
	}
}

func TestScriptLoad_ServerSHAAdoptsServerDigest(t *testing.T) {
	ctx := context.Background()
	hash := strings.Repeat("e", 40)
	c := &fakeScripter{hashToReturn: hash}

	s := NewScriptServerSHA("return 5")
	if err := s.Load(ctx, c).Err(); err != nil {
		t.Fatalf("Load() err: %v", err)
	}
	if s.Hash() != hash {
		t.Fatalf("Hash() = %q, want %q", s.Hash(), hash)
	}
}

func TestScriptServerSHA_Run_QueuedLoadFallsBackToEval(t *testing.T) {
	// A SCRIPT LOAD buffered in a pipeline answers with an empty digest until
	// the pipeline executes, so Run must not send EVALSHA "".
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: ""}

	s := NewScriptServerSHA("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.evalShaCalls != 0 {
		t.Fatalf("expected no EVALSHA, got %d calls with digest %q", c.evalShaCalls, c.lastEvalShaSHA)
	}
	if c.evalCalls != 1 {
		t.Fatalf("expected Eval 1 call, got %d", c.evalCalls)
	}
}

func TestScriptServerSHA_RunRO_QueuedLoadFallsBackToEvalRO(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{hashToReturn: ""}

	s := NewScriptServerSHA("return 1")
	if err := s.RunRO(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("RunRO() err: %v", err)
	}
	if c.evalShaROCalls != 0 {
		t.Fatalf("expected no EVALSHA_RO, got %d calls with digest %q", c.evalShaROCalls, c.lastEvalShaROSHA)
	}
	if c.evalROCalls != 1 {
		t.Fatalf("expected EvalRO 1 call, got %d", c.evalROCalls)
	}
}

// TestScriptRun_HealsNoScriptWithLoadThenDigest pins the self-healing
// sequence for the classic (client-computed SHA-1) script: NOSCRIPT must be
// repaired with SCRIPT LOAD + an EVALSHA retry, never with a full-source EVAL,
// and the next call must be a single digest call.
func TestScriptRun_HealsNoScriptWithLoadThenDigest(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{failFirstEvalShaWithNoScr: true}

	s := NewScript("return 1")
	want := s.Hash()
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}

	if c.evalShaCalls != 2 {
		t.Fatalf("expected EvalSha 2 calls (NOSCRIPT then retry), got %d", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call to heal the shard, got %d", c.scriptLoadCalls)
	}
	if c.evalCalls != 0 {
		t.Fatalf("expected no source EVAL after a successful reload, got %d", c.evalCalls)
	}
	if c.lastEvalShaSHA != want {
		t.Fatalf("retry sent digest %q, want %q", c.lastEvalShaSHA, want)
	}

	// Steady state: the healed shard answers one digest-sized round trip.
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("second Run() err: %v", err)
	}
	if c.evalShaCalls != 3 {
		t.Fatalf("expected a single extra EvalSha on the next call, got %d total", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("steady-state Run must not reload, got %d loads", c.scriptLoadCalls)
	}
	if c.evalCalls != 0 {
		t.Fatalf("steady-state Run must not send EVAL, got %d", c.evalCalls)
	}
}

func TestScriptRunRO_HealsNoScriptWithLoadThenDigest(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{failFirstEvalShaROWithNoScr: true}

	s := NewScript("return 1")
	want := s.Hash()
	if err := s.RunRO(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("RunRO() err: %v", err)
	}

	if c.evalShaROCalls != 2 {
		t.Fatalf("expected EvalShaRO 2 calls, got %d", c.evalShaROCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call, got %d", c.scriptLoadCalls)
	}
	if c.evalROCalls != 0 {
		t.Fatalf("expected no EvalRO fallback, got %d", c.evalROCalls)
	}
	if c.lastEvalShaROSHA != want {
		t.Fatalf("retry sent digest %q, want %q", c.lastEvalShaROSHA, want)
	}
}

// TestScriptRun_FallsBackToEvalWhenReloadFails keeps the last-resort
// guarantee: an unloadable shard (SCRIPT LOAD rejected) still makes progress
// through EVAL, which itself repopulates the cache.
func TestScriptRun_FallsBackToEvalWhenReloadFails(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{
		failFirstEvalShaWithNoScr: true,
		scriptLoadErr:             proto.RedisError("ERR noauth"),
	}

	s := NewScript("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.evalShaCalls != 1 {
		t.Fatalf("expected one failed EvalSha, got %d", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected one ScriptLoad attempt, got %d", c.scriptLoadCalls)
	}
	if c.evalCalls != 1 {
		t.Fatalf("expected EVAL fallback 1 call, got %d", c.evalCalls)
	}
}

// TestScriptRun_FallsBackToEvalWhenRetryStillNoScript covers the race window:
// the cache is flushed again between SCRIPT LOAD and the retry, or a proxy
// keeps answering NOSCRIPT.
func TestScriptRun_FallsBackToEvalWhenRetryStillNoScript(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{failEvalShaWithNoScr: true}

	s := NewScript("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.evalShaCalls != 2 {
		t.Fatalf("expected EvalSha twice (attempt + retry), got %d", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call, got %d", c.scriptLoadCalls)
	}
	if c.evalCalls != 1 {
		t.Fatalf("expected EVAL fallback 1 call, got %d", c.evalCalls)
	}
}

// TestScriptRun_QueuedLoadFallsBackToEval pins the deferred-face contract for
// the classic script: a SCRIPT LOAD buffered in a pipeline has no digest
// before Exec, but the client-computed digest is still available, so the
// helper retries EVALSHA with that digest and only uses EVAL when that retry
// also reports NOSCRIPT — it must never issue an EVALSHA with an empty digest.
func TestScriptRun_QueuedLoadFallsBackToEval(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{
		failEvalShaWithNoScr: true,
		queuedLoad:           true,
	}

	s := NewScript("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.evalShaCalls != 2 {
		t.Fatalf("expected EvalSha attempt plus digest retry, got %d", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 1 {
		t.Fatalf("expected ScriptLoad 1 call, got %d", c.scriptLoadCalls)
	}
	if c.evalCalls != 1 {
		t.Fatalf("expected EVAL fallback 1 call, got %d", c.evalCalls)
	}
}

// TestScriptRun_HotCacheIsOneRoundTrip pins the common path: when the digest
// is already cached server-side, Run is exactly one EVALSHA with no load and
// no source transmission.
func TestScriptRun_HotCacheIsOneRoundTrip(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{}

	s := NewScript("return 1")
	for i := 0; i < 3; i++ {
		if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
			t.Fatalf("Run %d err: %v", i, err)
		}
	}
	if c.evalShaCalls != 3 {
		t.Fatalf("expected 3 EvalSha calls, got %d", c.evalShaCalls)
	}
	if c.scriptLoadCalls != 0 || c.evalCalls != 0 {
		t.Fatalf("hot cache must need no load/eval, got loads=%d evals=%d", c.scriptLoadCalls, c.evalCalls)
	}
}

// TestScriptServerSHA_Run_HealsAndStaysDigestOnly repeats the healing check
// for the FIPS-style server-digest script, whose hash starts empty.
func TestScriptServerSHA_Run_HealsAndStaysDigestOnly(t *testing.T) {
	ctx := context.Background()
	c := &fakeScripter{
		hashToReturn:              strings.Repeat("f", 40),
		failFirstEvalShaWithNoScr: true,
	}

	s := NewScriptServerSHA("return 1")
	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("Run() err: %v", err)
	}
	if c.evalShaCalls != 2 || c.scriptLoadCalls != 1 || c.evalCalls != 0 {
		t.Fatalf("unexpected calls: evalsha=%d load=%d eval=%d", c.evalShaCalls, c.scriptLoadCalls, c.evalCalls)
	}
	if s.Hash() != c.hashToReturn {
		t.Fatalf("hash = %q, want %q", s.Hash(), c.hashToReturn)
	}

	if err := s.Run(ctx, c, []string{"k"}).Err(); err != nil {
		t.Fatalf("second Run() err: %v", err)
	}
	if c.evalShaCalls != 3 || c.scriptLoadCalls != 1 || c.evalCalls != 0 {
		t.Fatalf("steady state broken: evalsha=%d load=%d eval=%d", c.evalShaCalls, c.scriptLoadCalls, c.evalCalls)
	}
}
