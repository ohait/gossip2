package gossip

import (
	"testing"
	"time"
)

func newTestIdx() *idx {
	return &idx{
		closed:    make(chan struct{}),
		locks:     map[string]*lockEntry{},
		hiWater:   map[string]Version{},
		holds:     map[string]*LockHandle{},
		lockGrace: DefaultGrace,
		now:       time.Now,
	}
}

// The state machine driven by an injected clock: no sleeps, exact instants.
func TestLockStateMachine(t *testing.T) {
	t0 := time.Unix(1_000_000_000, 0)
	now := t0
	i := newTestIdx()
	i.now = func() time.Time { return now }

	ttl := 10 * time.Second
	grace := DefaultGrace // the quarantine does not scale with the ttl

	v, deadline, ok := i.Acquire("k", now.Add(ttl))
	if !ok || v == 0 {
		t.Fatalf("first acquire failed: v=%d ok=%v", v, ok)
	}
	if !deadline.Equal(t0.Add(ttl)) {
		t.Fatalf("deadline = %v, want %v", deadline, t0.Add(ttl))
	}

	// still held 9s in: a contender gets the wake instant back
	now = t0.Add(9 * time.Second)
	_, wake, ok := i.Acquire("k", now.Add(ttl))
	if ok {
		t.Fatal("key should still be held")
	}
	if !wake.Equal(t0.Add(ttl).Add(grace)) {
		t.Fatalf("wake = %v, want %v", wake, t0.Add(ttl).Add(grace))
	}

	// the holder extends: deadline moves, version moves, old version is dead
	now = t0.Add(9 * time.Second)
	v2, deadline2, err := i.ExtendLock("k", v, now.Add(ttl))
	if err != nil {
		t.Fatalf("extend failed: %v", err)
	}
	if v2 <= v {
		t.Fatalf("version did not move: %d -> %d", v, v2)
	}
	if !deadline2.Equal(now.Add(ttl)) {
		t.Fatalf("deadline after extend = %v, want %v", deadline2, now.Add(ttl))
	}
	if _, _, err := i.ExtendLock("k", v, now.Add(ttl)); err == nil {
		t.Fatal("the old version must not be able to extend")
	}
	if err := i.ReleaseLock("k", v); err == nil {
		t.Fatal("the old version must not be able to release")
	}

	// extend keeps the lease alive: a contender still cannot get in
	_, _, ok = i.Acquire("k", now.Add(ttl))
	if ok {
		t.Fatal("key should still be held after the extend")
	}

	// expiry is terminal: no extend, no release, no acquire
	now = deadline2.Add(time.Second)
	if _, _, err := i.ExtendLock("k", v2, now.Add(ttl)); err == nil {
		t.Fatal("extending an expired lease must fail")
	}
	if err := i.ReleaseLock("k", v2); err == nil {
		t.Fatal("releasing an expired lease must fail")
	}
	if _, _, ok := i.Acquire("k", now.Add(ttl)); ok {
		t.Fatal("the cooldown must block a new acquire")
	}

	// once the cooldown is over, the key is free
	now = deadline2.Add(grace)
	if _, _, ok := i.Acquire("k", now.Add(ttl)); !ok {
		t.Fatal("key should be free after the cooldown")
	}
}

func TestSweepLocks(t *testing.T) {
	t0 := time.Unix(1_000_000_000, 0)
	now := t0
	i := newTestIdx()
	i.now = func() time.Time { return now }

	if _, _, ok := i.Acquire("k", now.Add(time.Second)); !ok {
		t.Fatal("acquire failed")
	}

	now = t0.Add(time.Second) // expired, but in cooldown: entry stays
	if n := i.SweepLocks(); n != 0 {
		t.Fatalf("swept %d entries during the cooldown", n)
	}

	now = t0.Add(time.Second + DefaultGrace) // past deadline+grace
	if n := i.SweepLocks(); n != 1 {
		t.Fatalf("swept %d entries, want 1", n)
	}
	if len(i.locks) != 0 {
		t.Fatalf("lease table not empty: %d entries", len(i.locks))
	}
}

// The quarantine window is the same for a 1s lease and a 1h lease.
func TestGraceIsIndependentOfTTL(t *testing.T) {
	t0 := time.Unix(1_000_000_000, 0)
	now := t0
	i := newTestIdx()
	i.now = func() time.Time { return now }

	for _, ttl := range []time.Duration{time.Second, time.Minute, time.Hour} {
		i.locks = map[string]*lockEntry{}
		_, deadline, ok := i.Acquire("k", now.Add(ttl))
		if !ok {
			t.Fatalf("acquire of a %v lease failed", ttl)
		}

		now = deadline // just expired
		_, wake, ok := i.Acquire("k", now.Add(ttl))
		if ok {
			t.Fatalf("a %v lease must still be in quarantine at expiry", ttl)
		}
		if !wake.Equal(deadline.Add(DefaultGrace)) {
			t.Fatalf("quarantine for a %v lease is %v, want %v", ttl, wake.Sub(deadline), DefaultGrace)
		}

		now = deadline.Add(DefaultGrace)
		if _, _, ok := i.Acquire("k", now.Add(ttl)); !ok {
			t.Fatalf("key should be free after the %v quarantine", DefaultGrace)
		}
		now = t0
	}
}

// There are no implicit defaults: a client that does not say how long the
// quarantine lasts is refused, not quietly given one.
func TestConfigValidation(t *testing.T) {
	for _, cfg := range []Config{
		{},
		{Folder: t.TempDir()},
		{Folder: t.TempDir(), LockGrace: 0},
		{Folder: t.TempDir(), LockGrace: -time.Second},
	} {
		if _, err := cfg.New(); err == nil {
			t.Fatalf("config %+v should have been refused", cfg)
		}
	}

	cli, err := Config{Folder: t.TempDir(), LockGrace: 5 * time.Second}.New()
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer cli.Close()
	if got := cli.(*idx).lockGrace; got != 5*time.Second {
		t.Fatalf("grace is %v, want 5s", got)
	}
}

// Real-clock behaviour of the non-blocking acquire.
func TestTryLockContention(t *testing.T) {
	i := newTestIdx()
	i.lockGrace = 50 * time.Millisecond // short quarantine so the test stays fast
	ttl := 100 * time.Millisecond

	h1, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	if h1 == nil {
		t.Fatal("first lock returned a nil handle")
	}
	if h1.Expired() || h1.Key() != "k" {
		t.Fatalf("handle looks wrong: key=%q expired=%v", h1.Key(), h1.Expired())
	}

	// contention is (nil, nil): no waiting, no error
	h2, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("contended lock: %v", err)
	}
	if h2 != nil {
		t.Fatal("contended lock should return a nil handle")
	}

	// once the lease is released the key is free at once
	if err := h1.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	h3, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	if h3 == nil {
		t.Fatal("key should be free after the release")
	}
	// the new holder can extend its lease
	if err := h3.Extends(time.Now().Add(ttl)); err != nil {
		t.Fatalf("extend failed: %v", err)
	}
}

func TestReleaseFreesImmediately(t *testing.T) {
	i := newTestIdx()
	ttl := 10 * time.Second

	h, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	if err := h.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	h2, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("re-acquire after release should be immediate: %v", err)
	}
	if h2 == nil || h2.Key() != "k" {
		t.Fatal("wrong key")
	}
	if err := h.Release(); err == nil {
		t.Fatal("releasing twice must fail")
	}
}

// A re-acquire in the same clock tick must not reuse the old version: a stale
// handle must never be able to release the fresh lease.
func TestVersionNeverReused(t *testing.T) {
	t0 := time.Unix(1_000_000_000, 0)
	now := t0
	i := newTestIdx()
	i.now = func() time.Time { return now }

	h, err := i.TryLock("k", t0.Add(time.Second))
	if err != nil || h == nil {
		t.Fatalf("lock: %v", err)
	}
	if err := h.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	// same instant: the injected clock did not move
	h2, err := i.TryLock("k", now.Add(time.Second))
	if err != nil || h2 == nil {
		t.Fatalf("re-acquire: %v", err)
	}
	if err := h.Release(); err == nil {
		t.Fatal("a stale handle must not release the fresh lease")
	}
}

// Self-contention is (nil, nil) too: a client never re-acquires its own key.
func TestSelfContention(t *testing.T) {
	i := newTestIdx()
	ttl := 100 * time.Millisecond

	if _, err := i.TryLock("k", time.Now().Add(ttl)); err != nil {
		t.Fatalf("lock: %v", err)
	}
	h, err := i.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("self contention: %v", err)
	}
	if h != nil {
		t.Fatal("self contention should return a nil handle")
	}
}

func TestTryLockValidation(t *testing.T) {
	i := newTestIdx()
	for _, tc := range []struct {
		key    string
		expire time.Time
	}{
		{"", time.Now().Add(time.Second)},
		{"k", time.Time{}},
		{"k", time.Now().Add(-time.Second)},
		{"k", time.Now().Add(19 * time.Hour)},
		{string(make([]byte, 300)), time.Now().Add(time.Second)},
	} {
		if _, err := i.TryLock(tc.key, tc.expire); err == nil {
			t.Fatalf("TryLock(%q, %v) should have failed", tc.key, tc.expire)
		}
	}
}

// Leases are in memory only: a restart of the server (same folder) sees none,
// and closing the client releases what it holds.
func TestLeasesAreNotPersisted(t *testing.T) {
	folder := t.TempDir()

	i1, err := Config{Folder: folder, LockGrace: DefaultGrace}.New()
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	ttl := 10 * time.Second
	h, err := i1.TryLock("k", time.Now().Add(ttl))
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	if h == nil {
		t.Fatal("lock returned a nil handle")
	}
	if err := i1.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := h.Extends(time.Now().Add(ttl)); err == nil {
		t.Fatal("a handle from a closed client must not extend")
	}

	i2, err := Config{Folder: folder, LockGrace: DefaultGrace}.New()
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	defer i2.Close()
	if _, _, ok := i2.(*idx).Acquire("k", time.Now().Add(ttl)); !ok {
		t.Fatal("a fresh server must not inherit leases from disk")
	}
}
