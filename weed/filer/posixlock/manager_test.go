package posixlock

import (
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagerGrantAndConflict(t *testing.T) {
	m := NewManager()
	if _, granted, _ := m.TryLock("a", Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1}, Lease{}); !granted {
		t.Fatal("first lock should be granted")
	}
	if c, granted, _ := m.TryLock("a", Range{Start: 50, End: 149, Type: Write, Sid: 2, Owner: 1}, Lease{}); granted {
		t.Fatalf("overlapping lock from another session should conflict, got grant; conflict=%+v", c)
	}
	// A different key is independent.
	if _, granted, _ := m.TryLock("b", Range{Start: 0, End: 99, Type: Write, Sid: 2, Owner: 1}, Lease{}); !granted {
		t.Fatal("lock on a different key should be granted")
	}
}

func TestManagerUnlockCleansEmptyKeyAndIndex(t *testing.T) {
	m := NewManager()
	lk := Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1}
	m.TryLock("a", lk, Lease{})

	if !holds(m, Session{Sid: 1}, "a") {
		t.Fatal("session index should record the held key")
	}
	m.Unlock("a", Range{Start: 0, End: 99, Type: Unlock, Sid: 1, Owner: 1})

	if _, ok := m.byKey["a"]; ok {
		t.Fatal("empty set should be dropped from byKey")
	}
	if _, ok := m.sessions[Session{Sid: 1}]; ok {
		t.Fatal("session index should be pruned when it holds nothing")
	}
}

func TestManagerPartialUnlockKeepsIndex(t *testing.T) {
	m := NewManager()
	m.TryLock("a", Range{Start: 0, End: 49, Type: Write, Sid: 1, Owner: 1}, Lease{})
	m.TryLock("a", Range{Start: 100, End: 149, Type: Write, Sid: 1, Owner: 1}, Lease{})
	// Release one of the two ranges; the session still holds the other.
	m.Unlock("a", Range{Start: 0, End: 49, Type: Unlock, Sid: 1, Owner: 1})

	if !holds(m, Session{Sid: 1}, "a") {
		t.Fatal("session still holds a lock on the key; index must remain")
	}
	if _, ok := m.byKey["a"]; !ok {
		t.Fatal("key should remain while a lock is held")
	}
}

func TestManagerGetLk(t *testing.T) {
	m := NewManager()
	m.TryLock("a", Range{Start: 10, End: 50, Type: Write, Sid: 1, Owner: 1, Pid: 7}, Lease{})
	c, found := m.GetLk("a", Range{Start: 30, End: 70, Type: Read, Sid: 2, Owner: 1})
	if !found || c.Pid != 7 {
		t.Fatalf("expected conflict from pid 7, got %+v found=%v", c, found)
	}
	if _, found := m.GetLk("missing", Range{Start: 0, End: 1, Type: Write, Sid: 9, Owner: 9}); found {
		t.Fatal("missing key should report no conflict")
	}
}

func TestManagerReleasePosixOwnerKeepsFlockAndIndex(t *testing.T) {
	m := NewManager()
	m.TryLock("a", Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1}, Lease{})
	m.TryLock("a", Range{Start: 0, End: math.MaxUint64, Type: Write, Sid: 1, Owner: 1, IsFlock: true}, Lease{})

	m.ReleasePosixOwner("a", Session{Sid: 1}, 1)

	// flock lock for the same session remains, so the index must remain too.
	if !holds(m, Session{Sid: 1}, "a") {
		t.Fatal("session still holds the flock lock; index must remain")
	}
	if _, found := m.GetLk("a", Range{Start: 0, End: 10, Type: Write, Sid: 2, Owner: 2, IsFlock: true}); !found {
		t.Fatal("flock lock should survive ReleasePosixOwner")
	}
	if _, found := m.GetLk("a", Range{Start: 0, End: 10, Type: Write, Sid: 2, Owner: 2}); found {
		t.Fatal("fcntl lock should be gone after ReleasePosixOwner")
	}
}

func TestManagerReleaseSessionReapsAcrossKeys(t *testing.T) {
	m := NewManager()
	m.TryLock("a", Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1}, Lease{})
	m.TryLock("b", Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 2}, Lease{})
	m.TryLock("b", Range{Start: 200, End: 299, Type: Write, Sid: 2, Owner: 1}, Lease{})

	m.ReleaseSession(Session{Sid: 1})

	if _, ok := m.sessions[Session{Sid: 1}]; ok {
		t.Fatal("reaped session should be gone from the index")
	}
	if _, ok := m.byKey["a"]; ok {
		t.Fatal("key a held only session 1's lock and should be dropped")
	}
	// Session 2's lock on b survives.
	if _, found := m.GetLk("b", Range{Start: 200, End: 299, Type: Write, Sid: 9, Owner: 9}); !found {
		t.Fatal("session 2's lock on b should remain after reaping session 1")
	}
	if !holds(m, Session{Sid: 2}, "b") {
		t.Fatal("session 2 index entry should remain")
	}
}

func TestManagerReapsOnlyStaleLeasedSessions(t *testing.T) {
	m := NewManager()
	// Session 1: holds a lock, leased but stale (renewed long ago).
	m.TryLock("a", Range{Start: 0, End: 99, Type: Write, Sid: 1, Owner: 1}, Lease{})
	m.Renew("", Session{Sid: 1}, Lease{})
	m.sessions[Session{Sid: 1}].lastSeen = time.Now().Add(-time.Hour)
	// Session 2: holds a lock, leased and fresh.
	m.TryLock("b", Range{Start: 0, End: 99, Type: Write, Sid: 2, Owner: 1}, Lease{})
	m.Renew("", Session{Sid: 2}, Lease{})
	// Session 3: holds a lock taken just now, not renewed yet: its first
	// keepalive is still due, so it must not be reaped.
	m.TryLock("c", Range{Start: 0, End: 99, Type: Write, Sid: 3, Owner: 1}, Lease{})

	reaped := m.ReapExpired(30 * time.Second)

	if len(reaped) != 1 || reaped[0] != 1 {
		t.Fatalf("only the stale leased session should be reaped, got %v", reaped)
	}
	if _, ok := m.byKey["a"]; ok {
		t.Fatal("stale session's lock should be gone")
	}
	if _, ok := m.byKey["b"]; !ok {
		t.Fatal("fresh session's lock must remain")
	}
	if _, ok := m.byKey["c"]; !ok {
		t.Fatal("a session whose first keepalive is still due must not be reaped")
	}
	if _, ok := m.sessions[Session{Sid: 1}]; ok {
		t.Fatal("reaped session's lease entry should be cleared")
	}
}

// A mount killed before its first keepalive never renewed its session. Its
// locks must still go once the TTL has passed since they were granted, or they
// block every other mount until the filer restarts.
func TestManagerReapsSessionThatDiedBeforeItsFirstKeepalive(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewManagerWithClock(func() time.Time { return now })
	if _, granted, _ := m.TryLock("a", Range{Start: 0, End: 0, Type: Read, Sid: 1, Owner: 1}, Lease{}); !granted {
		t.Fatal("lock not granted")
	}
	now = now.Add(10 * time.Second)
	if reaped := m.ReapExpired(15 * time.Second); len(reaped) != 0 {
		t.Fatalf("reaped %v within the TTL of the grant", reaped)
	}
	now = now.Add(10 * time.Second)
	if reaped := m.ReapExpired(15 * time.Second); len(reaped) != 1 || reaped[0] != 1 {
		t.Fatalf("reaped %v, want the dead session 1", reaped)
	}
	if _, found := m.GetLk("a", Range{Start: 0, End: 0, Type: Write, Sid: 2, Owner: 1}); found {
		t.Fatal("the dead session's lock still blocks another session")
	}
}

// A renewing mount that churns short locks may hold none when its keepalive
// ticks, so it sends none for a while. A lock it is granted then must not be
// reaped with the lease the missed keepalives let lapse: the lease runs from
// the grant (stress-ng flock, qual-metadata 2026-12-07: a reaped LOCK_EX let a
// second open of the same process take LOCK_EX too).
func TestManagerGrantRenewsLeasedSession(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewManagerWithClock(func() time.Time { return now })
	m.Renew("a", Session{Sid: 1}, Lease{})
	now = now.Add(20 * time.Second)
	if _, granted, _ := m.TryLock("a", Range{Start: 0, End: math.MaxUint64, Type: Write, Sid: 1, Owner: 1, IsFlock: true}, Lease{}); !granted {
		t.Fatal("lock not granted")
	}
	now = now.Add(time.Second)
	if reaped := m.ReapExpired(15 * time.Second); len(reaped) != 0 {
		t.Fatalf("reaped %v a second after a grant", reaped)
	}
	if _, granted, _ := m.TryLock("a", Range{Start: 0, End: math.MaxUint64, Type: Write, Sid: 1, Owner: 2, IsFlock: true}, Lease{}); granted {
		t.Fatal("a second open got LOCK_EX while the first holds it")
	}
	now = now.Add(16 * time.Second)
	if reaped := m.ReapExpired(15 * time.Second); len(reaped) != 1 || reaped[0] != 1 {
		t.Fatalf("reaped %v, want session 1 once the TTL passed since its grant", reaped)
	}
}

// Mutual exclusion under concurrent whole-file flock churn through the Manager:
// at most one owner may believe it holds the exclusive lock at any instant.
func TestManagerConcurrentFlockMutualExclusion(t *testing.T) {
	m := NewManager()
	const (
		key     = "inode"
		workers = 16
		iters   = 400
	)
	var (
		wg      sync.WaitGroup
		holder  atomic.Int64
		overlap atomic.Int32
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			lk := Range{Start: 0, End: math.MaxUint64, Type: Write, Sid: uint64(id + 1), Owner: 1, IsFlock: true}
			unlock := lk
			unlock.Type = Unlock
			token := int64(id + 1)
			for i := 0; i < iters; i++ {
				for {
					if _, granted, _ := m.TryLock(key, lk, Lease{}); granted {
						break
					}
					runtime.Gosched()
				}
				if prev := holder.Swap(token); prev != 0 {
					overlap.Add(1)
				}
				runtime.Gosched()
				if !holder.CompareAndSwap(token, 0) {
					overlap.Add(1)
				}
				m.Unlock(key, unlock)
			}
		}(w)
	}
	wg.Wait()
	if n := overlap.Load(); n != 0 {
		t.Fatalf("mutual exclusion violated %d times", n)
	}
	if len(m.byKey) != 0 {
		t.Fatalf("all locks released; byKey should be empty, got %d", len(m.byKey))
	}
	if len(m.sessions) != 0 {
		t.Fatalf("all locks released; sessions should be empty, got %d", len(m.sessions))
	}
}

func holds(m *Manager, ss Session, key string) bool {
	st := m.sessions[ss]
	if st == nil {
		return false
	}
	_, ok := st.keys[key]
	return ok
}
