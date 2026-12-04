package gossip

import (
	"errors"
	"fmt"
	"time"

	"github.com/ohait/forego/utils/prom"
)

// how long a lock was held, by how its lease ended: an explicit "released",
// or expired and quarantined through the grace window ("grace").
// Expired leases are measured until their deadline: the grace window is a
// quarantine, not a hold.
var lockReleaseDur = prom.Register("gossip2_lock_release_duration_seconds", &prom.Histogram{
	Labels: []string{"state"}, // state is "released" or "grace"
})

// how long we waited for a lock to be acquired
// TODO: not wired yet — there is nothing to measure: TryLock is single-shot
// and the wire Timeout field is not acted on. Implement together with the
// blocking-acquire feature.
var lockAcquireDur = prom.Register("gossip2_lock_acquire_duration_seconds", &prom.Histogram{
	Labels: []string{"state"}, // state is "ok" or "timeout"
})

// how many leases expired without an explicit release: crashed clients or
// misconfigured TTLs. Timing the sweep itself would be pointless (in-memory,
// microseconds); the count is the signal.
var locksExpired = prom.Register("gossip2_locks_expired_count", &prom.Counter{})

// Lease-based locks: a short-lived, in-memory lock on a key.
//
// A lease goes through three states:
//
//	t0 ─────────────── t0+T ─────────────── t0+T+G ─────────────►
//	   ACTIVE              COOLDOWN              FREE
//
// Expiry is terminal: an expired lease can neither be extended nor released.
// The cooldown (grace) is a quarantine so the previous holder's in-flight work
// cannot overlap with a new holder. It is a fixed recovery window, independent
// of the lease length: a short lease does not mean the old holder finished quickly.
// An explicit Release skips the cooldown: the key is free immediately.
//
// Ownership is proven by the CAS version of the lease, which the handle keeps
// internally. It is deliberately not exposed: a live handle is by construction
// the only one holding that version.
//
// Contention is not an error: TryLock returns a nil handle and a nil error
// when the key is held. Errors are reserved for real failures.

const (
	MinLockTTL    = time.Second
	MaxLockTTL    = 18 * time.Hour
	MaxLockWait   = time.Hour
	MaxLockKeyLen = 256 // the wire format caps ids at 256 bytes
	MaxLockMsg    = 1 << 10
	DefaultGrace  = 30 * time.Second // quarantine after expiry, independent of lease length
)

// LockHandle is a lease the caller owns. One struct serves both the local and
// the TCP client: they differ only in the extend/release closures Lock plugs in.
type LockHandle struct {
	key      string
	version  Version // CAS proof of ownership, deliberately not exposed
	deadline time.Time

	extend  func(v Version, expire time.Time) (Version, time.Time, error)
	release func(v Version) error
}

func NewLockHandle(key string, version Version, deadline time.Time,
	extend func(v Version, expire time.Time) (Version, time.Time, error),
	release func(v Version) error,
) *LockHandle {
	return &LockHandle{key: key, version: version, deadline: deadline, extend: extend, release: release}
}

func (h *LockHandle) Key() string { return h.key }

// Expired is a local, approximate check (client clock, no cooldown awareness).
// The server is authoritative: Extends is the real answer.
func (h *LockHandle) Expired() bool { return !time.Now().Before(h.deadline) }

func (h *LockHandle) Deadline() time.Time { return h.deadline }

// Extends renews the lease until expire. Note the server takes
// max(current deadline, expire): a smaller expire never shortens the lease.
func (h *LockHandle) Extends(expire time.Time) error {
	if h.extend == nil {
		return fmt.Errorf("lock handle is not bound to a lease")
	}
	v, deadline, err := h.extend(h.version, expire)
	if err != nil {
		return err
	}
	h.version = v
	h.deadline = deadline
	return nil
}

func (h *LockHandle) Release() error {
	if h.release == nil {
		return fmt.Errorf("lock handle is not bound to a lease")
	}
	return h.release(h.version)
}

func ValidateLockKey(key string) error {
	if key == "" {
		return fmt.Errorf("lock key cannot be empty")
	}
	if len(key) > MaxLockKeyLen {
		return fmt.Errorf("lock key too long: %d (max %d)", len(key), MaxLockKeyLen)
	}
	return nil
}

// ValidateExpire checks that expire is a sane absolute deadline: after now,
// and within MaxLockTTL of it.
func ValidateExpire(expire, now time.Time) error {
	d := expire.Sub(now)
	if d <= 0 {
		return fmt.Errorf("lock expire must be in the future")
	}
	if d > MaxLockTTL {
		return fmt.Errorf("lock expire too far ahead: %v (max %v)", d, MaxLockTTL)
	}
	return nil
}

func ValidateTimeout(timeout time.Duration) error {
	if timeout <= 0 {
		return fmt.Errorf("lock timeout must be positive")
	}
	if timeout > MaxLockWait {
		return fmt.Errorf("lock timeout too long: %v (max %v)", timeout, MaxLockWait)
	}
	return nil
}

// Acquire is the raw acquire primitive. On success it returns the lease
// version and the deadline; on failure it returns the instant the key becomes free.
func (i *idx) Acquire(key string, expire time.Time) (Version, time.Time, bool) {
	i.lockMu.Lock()
	defer i.lockMu.Unlock()

	now := i.now()
	if err := ValidateExpire(expire, now); err != nil {
		return 0, now, false
	}
	e := i.locks[key]
	if e != nil {
		freeAt := e.deadline.Add(i.lockGrace)
		if now.Before(freeAt) {
			return 0, freeAt, false
		}
		// the previous lease expired and is being overwritten: its hold
		// duration is reported by SweepLocks, not here — observing it in
		// both places would double-count leases that die and get overwritten
		// within one sweep tick.
	}
	if e == nil {
		e = &lockEntry{key: key}
		i.locks[key] = e
	}
	e.version = max(Version(now.UnixNano()), i.hiWater[key]+1)
	i.hiWater[key] = e.version
	e.acquiredAt = now
	e.deadline = expire
	return e.version, e.deadline, true
}

func (i *idx) ExtendLock(key string, version Version, expire time.Time) (Version, time.Time, error) {
	i.lockMu.Lock()
	defer i.lockMu.Unlock()

	now := i.now()
	if err := ValidateExpire(expire, now); err != nil {
		return 0, time.Time{}, err
	}
	e := i.locks[key]
	if e == nil {
		return 0, time.Time{}, fmt.Errorf("lock %q does not exist", key)
	}
	if e.version != version {
		return 0, time.Time{}, fmt.Errorf("lock %q is held by someone else", key)
	}
	if !now.Before(e.deadline) {
		return 0, e.deadline, fmt.Errorf("lock %q expired at %s", key, e.deadline.Format(time.RFC3339))
	}
	e.version = max(Version(now.UnixNano()), e.version+1)
	i.hiWater[key] = e.version
	if e.deadline.After(expire) {
		expire = e.deadline
	}
	e.deadline = expire
	return e.version, e.deadline, nil
}

func (i *idx) ReleaseLock(key string, version Version) error {
	i.lockMu.Lock()
	defer i.lockMu.Unlock()

	e := i.locks[key]
	if e == nil {
		return fmt.Errorf("lock %q is not held", key)
	}
	if e.version != version {
		return fmt.Errorf("lock %q is held by someone else", key)
	}
	now := i.now()
	if !now.Before(e.deadline) {
		return fmt.Errorf("lock %q has expired", key)
	}
	lockReleaseDur.Observe(now.Sub(e.acquiredAt).Seconds(), "released")
	delete(i.locks, key)
	return nil
}

// SweepLocks is hygiene only: correctness comes from the acquire path above
// overwriting dead entries. It runs on the compaction tick (5s), so a dead
// entry can linger at most one tick without affecting who can acquire the key.
// Returns the number of entries removed.
func (i *idx) SweepLocks() int {
	i.lockMu.Lock()
	defer i.lockMu.Unlock()

	now := i.now()
	n := 0
	for key, e := range i.locks {
		if !now.Before(e.deadline.Add(i.lockGrace)) {
			lockReleaseDur.Observe(e.deadline.Sub(e.acquiredAt).Seconds(), "grace")
			delete(i.locks, key)
			// the quarantine is over: a stale handle from before this point
			// can no longer collide with a future version of the key
			delete(i.hiWater, key)
			n++
		}
	}
	locksExpired.Observe(float64(n))
	return n
}

// TryLock acquires a lease on key until expire without waiting. When the key
// is held it returns a nil handle and a nil error: contention is an expected
// outcome, not a failure. Errors are reserved for real problems (bad
// arguments, a closed client).
func (i *idx) TryLock(key string, expire time.Time) (*LockHandle, error) {
	if err := ValidateLockKey(key); err != nil {
		return nil, err
	}
	if err := ValidateExpire(expire, i.now()); err != nil {
		return nil, err
	}
	select {
	case <-i.closed:
		return nil, errors.New("client closed")
	default:
	}
	v, deadline, ok := i.Acquire(key, expire)
	if !ok {
		return nil, nil
	}
	h := NewLockHandle(key, v, deadline,
		func(ver Version, exp time.Time) (Version, time.Time, error) {
			return i.ExtendLock(key, ver, exp)
		},
		func(ver Version) error {
			return i.ReleaseLock(key, ver)
		})
	i.lockMu.Lock()
	i.holds[key] = h
	i.lockMu.Unlock()
	return h, nil
}
