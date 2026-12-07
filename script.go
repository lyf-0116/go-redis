package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
)

type Scripter interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) *Cmd
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) *Cmd
	EvalRO(ctx context.Context, script string, keys []string, args ...interface{}) *Cmd
	EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...interface{}) *Cmd
	ScriptExists(ctx context.Context, hashes ...string) *BoolSliceCmd
	ScriptLoad(ctx context.Context, script string) *StringCmd
}

var (
	_ Scripter = (*Client)(nil)
	_ Scripter = (*Ring)(nil)
	_ Scripter = (*ClusterClient)(nil)
)

// ErrScriptDigestMismatch is returned by Script.Load when SCRIPT LOAD answers
// with a digest that differs from the SHA-1 computed by NewScript. The local
// digest is kept so EVALSHA stays pinned to this script's source.
var ErrScriptDigestMismatch = errors.New("redis: SCRIPT LOAD returned a digest that does not match the client-computed SHA-1")

// errNoScriptDigest reports that a successful SCRIPT LOAD carries no digest,
// which means the command is still queued and has not been executed. It only
// steers ensureHash's callers to the EVAL fallback, so it never reaches them.
var errNoScriptDigest = errors.New("redis: SCRIPT LOAD has not returned a digest yet")

type Script struct {
	src       string
	mu        sync.RWMutex
	hash      string
	serverSHA bool // if true: do not compute SHA-1 in Go; load digest from Redis (SCRIPT LOAD)
}

func NewScript(src string) *Script {
	h := sha1.New()
	_, _ = io.WriteString(h, src)

	return &Script{
		src:       src,
		hash:      hex.EncodeToString(h.Sum(nil)),
		serverSHA: false,
	}
}

// NewScriptServerSHA creates a Script that avoids computing SHA-1 in Go.
// The digest is obtained from Redis via SCRIPT LOAD (server-side hashing),
// then EVALSHA/EVALSHA_RO is used.
func NewScriptServerSHA(src string) *Script {
	return &Script{
		src:       src,
		serverSHA: true,
	}
}

func (s *Script) Hash() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hash
}

func (s *Script) Load(ctx context.Context, c Scripter) *StringCmd {
	cmd := c.ScriptLoad(ctx, s.src)
	if err := cmd.Err(); err != nil {
		return cmd
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.serverSHA {
		// s.hash is SHA-1(s.src) computed in NewScript, and SCRIPT LOAD returns
		// that same digest. A different value is a protocol violation; keeping
		// the local one means EVALSHA stays pinned to this script instead of
		// running whatever the server holds under the returned digest.
		// Val is empty while the command is still queued in a pipeline.
		// Redis treats digests case-insensitively, so compare that way too.
		if v := cmd.Val(); v != "" && !strings.EqualFold(v, s.hash) {
			cmd.SetErr(fmt.Errorf("%w: got %q, want %q", ErrScriptDigestMismatch, v, s.hash))
		}
		return cmd
	}

	s.hash = cmd.Val()
	return cmd
}

func (s *Script) Exists(ctx context.Context, c Scripter) *BoolSliceCmd {
	s.mu.RLock()
	hash := s.hash
	serverSHA := s.serverSHA
	s.mu.RUnlock()
	if hash == "" && serverSHA {
		// For server-side scripts, obtain digest from Redis first.
		// If hash is empty, it means SCRIPT LOAD was not called yet, so we check existence of empty hash which will return false.
		// This avoids unnecessary SCRIPT LOAD just to check existence.
		if err := s.ensureHash(ctx, c); err != nil {
			return c.ScriptExists(ctx, "")
		}
		s.mu.RLock()
		hash = s.hash
		s.mu.RUnlock()
	}
	if hash == "" {
		return c.ScriptExists(ctx, "")
	}
	return c.ScriptExists(ctx, hash)
}

func (s *Script) Eval(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	return c.Eval(ctx, s.src, keys, args...)
}

func (s *Script) EvalRO(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	return c.EvalRO(ctx, s.src, keys, args...)
}

// ensureHash ensures that s.hash is populated by using SCRIPT LOAD.
// It never calls SHA-1 in Go; Redis computes and returns the digest.
func (s *Script) ensureHash(ctx context.Context, c Scripter) error {
	// Fast path: read lock, return if hash is already set.
	s.mu.RLock()
	if s.hash != "" {
		s.mu.RUnlock()
		return nil
	}
	s.mu.RUnlock()

	// Slow path: acquire write lock and load.
	s.mu.Lock()
	if s.hash != "" {
		s.mu.Unlock()
		return nil
	}
	cmd := c.ScriptLoad(ctx, s.src)
	if err := cmd.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	hash := cmd.Val()
	if hash == "" {
		// No digest yet: the load is only queued, as in a pipeline (a buffered
		// command answers Err() == nil and Val() == "" until Exec). Redis never
		// returns an empty digest, so caching this value would make every later
		// EVALSHA carry "". Reporting it lets the callers fall back to EVAL with
		// the source, which the same pipeline can execute.
		s.mu.Unlock()
		return errNoScriptDigest
	}
	s.hash = hash
	s.mu.Unlock()
	return nil
}

func (s *Script) EvalSha(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	// Default behavior: use client-side SHA-1 computed in NewScript.
	if !s.serverSHA {
		s.mu.RLock()
		hash := s.hash
		s.mu.RUnlock()
		return c.EvalSha(ctx, hash, keys, args...)
	}

	// Server-side SHA via SCRIPT LOAD + EVALSHA.
	if err := s.ensureHash(ctx, c); err != nil {
		return s.Eval(ctx, c, keys, args...)
	}

	s.mu.RLock()
	hash := s.hash
	s.mu.RUnlock()

	r := c.EvalSha(ctx, hash, keys, args...)
	if HasErrorPrefix(r.Err(), "NOSCRIPT") {
		// Script cache was flushed; reload and retry once.
		if err := s.ensureHash(ctx, c); err != nil {
			return s.Eval(ctx, c, keys, args...)
		}
		s.mu.RLock()
		hash = s.hash
		s.mu.RUnlock()
		return c.EvalSha(ctx, hash, keys, args...)
	}

	return r
}

func (s *Script) EvalShaRO(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	if !s.serverSHA {
		s.mu.RLock()
		hash := s.hash
		s.mu.RUnlock()
		return c.EvalShaRO(ctx, hash, keys, args...)
	}

	if err := s.ensureHash(ctx, c); err != nil {
		return s.EvalRO(ctx, c, keys, args...)
	}

	s.mu.RLock()
	hash := s.hash
	s.mu.RUnlock()

	r := c.EvalShaRO(ctx, hash, keys, args...)
	if HasErrorPrefix(r.Err(), "NOSCRIPT") {
		if err := s.ensureHash(ctx, c); err != nil {
			return s.EvalRO(ctx, c, keys, args...)
		}
		s.mu.RLock()
		hash = s.hash
		s.mu.RUnlock()
		return c.EvalShaRO(ctx, hash, keys, args...)
	}

	return r
}

// Run optimistically uses EVALSHA to run the script. On NOSCRIPT it heals the
// server-side script cache with SCRIPT LOAD and retries EVALSHA, so a script
// missing on one shard (after a scale-out, restart, failover or SCRIPT FLUSH)
// recovers to a single digest-sized call instead of paying a full-source EVAL
// on every subsequent request. EVAL with the source remains the last-resort
// fallback when the reload cannot be completed.
func (s *Script) Run(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	return s.run(ctx, c, keys, args, false)
}

// RunRO optimistically uses EVALSHA_RO to run the script. It applies the same
// SCRIPT LOAD + EVALSHA_RO self-healing as Run and falls back to EVAL_RO only
// when the reload cannot be completed.
func (s *Script) RunRO(ctx context.Context, c Scripter, keys []string, args ...interface{}) *Cmd {
	return s.run(ctx, c, keys, args, true)
}

// run implements the EVALSHA, SCRIPT LOAD, EVALSHA retry, EVAL fallback
// sequence. The read-only flag selects the _RO command variants.
//
// On a deferred (autopipeline/pipeline) face the first EVALSHA is only
// buffered, so its error is not readable yet: nothing is awaited here and the
// buffered command is returned as-is, preserving the one-round-trip batching
// contract. NOSCRIPT healing on that face happens when the caller reads the
// result and retries, the same behavior the previous EVAL fallback relied on.
func (s *Script) run(ctx context.Context, c Scripter, keys []string, args []interface{}, readOnly bool) *Cmd {
	first := s.evalSha(ctx, c, keys, args, readOnly)
	if !isNoScriptErr(first.Err()) {
		return first
	}

	// Reload through SCRIPT LOAD. For server-side digests this also refreshes
	// the cached hash. A queued load (pipelined face) carries no digest yet, in
	// which case there is nothing safe to retry with: let EVAL carry the
	// source, exactly as before.
	load := c.ScriptLoad(ctx, s.src)
	if err := load.Err(); err != nil {
		return s.eval(ctx, c, keys, args, readOnly)
	}
	if s.serverSHA {
		if digest := load.Val(); digest != "" {
			s.mu.Lock()
			s.hash = digest
			s.mu.Unlock()
		} else {
			return s.eval(ctx, c, keys, args, readOnly)
		}
	}

	s.mu.RLock()
	hash := s.hash
	s.mu.RUnlock()
	if hash == "" {
		return s.eval(ctx, c, keys, args, readOnly)
	}

	var retry *Cmd
	if readOnly {
		retry = c.EvalShaRO(ctx, hash, keys, args...)
	} else {
		retry = c.EvalSha(ctx, hash, keys, args...)
	}
	if isNoScriptErr(retry.Err()) {
		// The cache can be flushed again between the load and the retry, and a
		// misbehaving proxy may answer NOSCRIPT regardless. EVAL with the
		// source still guarantees progress and itself repopulates the cache.
		return s.eval(ctx, c, keys, args, readOnly)
	}
	return retry
}

func (s *Script) evalSha(ctx context.Context, c Scripter, keys []string, args []interface{}, readOnly bool) *Cmd {
	if readOnly {
		return s.EvalShaRO(ctx, c, keys, args...)
	}
	return s.EvalSha(ctx, c, keys, args...)
}

func (s *Script) eval(ctx context.Context, c Scripter, keys []string, args []interface{}, readOnly bool) *Cmd {
	if readOnly {
		return s.EvalRO(ctx, c, keys, args...)
	}
	return s.Eval(ctx, c, keys, args...)
}

// isNoScriptErr reports whether err means "this digest is not cached", whether
// it arrived already normalized to ErrNoScript or as the server's raw NOSCRIPT
// error. Both are accepted because the Eval wrappers only normalize when the
// result is readable without blocking — on the deferred autopipeline face the
// raw error reaches here untouched (see cmdable.eval).
func isNoScriptErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrNoScript) || HasErrorPrefix(err, "NOSCRIPT")
}
