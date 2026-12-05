package mount

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// randomPosixSid returns a process-stable, cluster-unique-enough session id for
// this mount, used to namespace lock owners so the same FUSE owner value on a
// different mount never aliases, and to scope lease-based reaping.
func randomPosixSid() uint64 {
	return binary.BigEndian.Uint64(util.RandomBytes(8))
}

// Routed POSIX locking: when -dlm is set, advisory locks are serialized on the
// inode's owner filer instead of in this mount's local table, so locks are
// honored across mounts. The mount calls its filer and relies on filer-side
// forwarding to reach the owner. Blocking (SetLkw) is client-side polling — there
// is no server-side wait queue.

const (
	posixLockMinBackoff = 5 * time.Millisecond
	posixLockMaxBackoff = 200 * time.Millisecond
	posixLockKeyPrefix  = "s3.fuse.lock:"
	// posixLockReleaseTimeout bounds the background unlock/release RPCs. They run
	// off the syscall path (close/flush) and must not be cancelled by an
	// interrupt, but a deadline keeps a slow or unreachable filer from blocking
	// close indefinitely. It also bounds each keepalive RPC.
	posixLockReleaseTimeout = 5 * time.Second
	// posixKeepaliveInterval renews the session lease well within the filer's
	// posixLockSessionTTL (15s) so a live mount is never reaped.
	posixKeepaliveInterval = 5 * time.Second
)

// posixLockHint records, per inode, which owners this mount has taken fcntl locks
// for. Flush consults it to force a synchronous close and route a release without
// an RPC on every close(). It is a superset hint: an extra sync flush or a no-op
// release RPC is harmless, a missed release is not — so it is added on grant and
// cleared on close (which drops the owner's POSIX locks per POSIX semantics).
type posixLockHint struct {
	mu sync.Mutex
	m  map[uint64]map[uint64]struct{}
}

func newPosixLockHint() *posixLockHint {
	return &posixLockHint{m: make(map[uint64]map[uint64]struct{})}
}

func (h *posixLockHint) add(inode, owner uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	owners := h.m[inode]
	if owners == nil {
		owners = make(map[uint64]struct{})
		h.m[inode] = owners
	}
	owners[owner] = struct{}{}
}

func (h *posixLockHint) has(inode, owner uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.m[inode][owner]
	return ok
}

func (h *posixLockHint) drop(inode, owner uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if owners := h.m[inode]; owners != nil {
		delete(owners, owner)
		if len(owners) == 0 {
			delete(h.m, inode)
		}
	}
}

// posixKeyStripes orders this mount's lock calls on a key against its
// re-assertion of the key's locks. A re-assertion replaces the session's locks
// on the key at the owner filer with the mirror's, so the mirror it sends must
// be the session's state at the owner when the owner applies it: a lock granted
// or released between the snapshot and its arrival would be undone, and a lock
// granted to one process of this mount dropped while that process still holds
// it, so the next process gets it too. Lock calls hold their key's stripe
// shared across the RPC and the mirror update; a re-assertion holds it
// exclusively across reading the mirror and the RPC.
type posixKeyStripes [64]sync.RWMutex

func (s *posixKeyStripes) forKey(key string) *sync.RWMutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &s[h.Sum32()%uint32(len(s))]
}

// posixLockKeyForInode resolves a FUSE inode to its cluster-stable lock identity:
// the HardLinkId for a hardlinked file (so all names share one owner and table),
// else the path. POSIX locks are inode-scoped, so this must never be the FUSE
// NodeId (mount-local) for a multi-named inode.
func (wfs *WFS) posixLockKeyForInode(inode uint64) (string, bool) {
	path, status := wfs.inodeToPath.GetPath(inode)
	if status != fuse.OK {
		return "", false
	}
	if entry, _, st := wfs.maybeLoadEntry(context.Background(), path); st == fuse.OK && entry != nil && len(entry.HardLinkId) > 0 {
		return posixLockKeyPrefix + "hl:" + hex.EncodeToString(entry.HardLinkId), true
	}
	return posixLockKeyPrefix + string(path), true
}

func posixLockTypeToWire(typ uint32) uint32 {
	switch typ {
	case f_RDLCK:
		return posixlock.Read
	case f_WRLCK:
		return posixlock.Write
	default:
		return posixlock.Unlock
	}
}

func posixLockTypeFromWire(typ uint32) uint32 {
	switch typ {
	case posixlock.Read:
		return f_RDLCK
	case posixlock.Write:
		return f_WRLCK
	default:
		return f_UNLCK
	}
}

func (wfs *WFS) posixRangeFromLkIn(in *fuse.LkIn) posixlock.Range {
	return posixlock.Range{
		Start:   in.Lk.Start,
		End:     in.Lk.End,
		Type:    posixLockTypeToWire(in.Lk.Typ),
		Sid:     wfs.posixSid,
		Owner:   in.Owner,
		Pid:     in.Lk.Pid,
		IsFlock: in.LkFlags&fuse.FUSE_LK_FLOCK != 0,
	}
}

// posixLockContext derives a context from the FUSE cancel channel so an
// interrupted lock syscall aborts its in-flight RPC. The caller must call the
// returned func to release the watcher goroutine.
func posixLockContext(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancelFn := context.WithCancel(context.Background())
	if cancel != nil {
		go func() {
			select {
			case <-cancel:
				cancelFn()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancelFn
}

// tryPosixLock asks the key's owner filer for lk, sending along the locks lk's
// owner already holds on key. A fresh owner, still rebuilding its table from
// re-assertions, grants at once a request those holdings cover (a downgrade or
// narrowing) instead of deferring it: SQLite treats a refused
// EXCLUSIVE-to-SHARED downgrade as SQLITE_IOERR_RDLOCK, not as a retry.
func (wfs *WFS) tryPosixLock(ctx context.Context, key string, lk posixlock.Range) (*filer_pb.PosixLockResponse, error) {
	held := wfs.posixOwn.OwnerLocks(key, lk)
	return wfs.callPosixLockWith(ctx, key, filer_pb.PosixLockOp_TRY_LOCK, lk, held)
}

func (wfs *WFS) callPosixLock(ctx context.Context, key string, op filer_pb.PosixLockOp, lk posixlock.Range) (*filer_pb.PosixLockResponse, error) {
	return wfs.callPosixLockWith(ctx, key, op, lk, nil)
}

func (wfs *WFS) callPosixLockWith(ctx context.Context, key string, op filer_pb.PosixLockOp, lk posixlock.Range, held []posixlock.Range) (*filer_pb.PosixLockResponse, error) {
	var pbHeld []*filer_pb.PosixLockRange
	for _, l := range held {
		pbHeld = append(pbHeld, &filer_pb.PosixLockRange{
			Start: l.Start, End: l.End, Type: l.Type,
			Sid: l.Sid, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock,
		})
	}
	var resp *filer_pb.PosixLockResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var e error
		resp, e = client.PosixLock(ctx, &filer_pb.PosixLockRequest{
			Key: key,
			Op:  op,
			Lock: &filer_pb.PosixLockRange{
				Start: lk.Start, End: lk.End, Type: lk.Type,
				Sid: lk.Sid, Owner: lk.Owner, Pid: lk.Pid, IsFlock: lk.IsFlock,
			},
			Locks: pbHeld,
		})
		return e
	})
	return resp, err
}

func (wfs *WFS) routedGetLk(cancel <-chan struct{}, in *fuse.LkIn, out *fuse.LkOut) fuse.Status {
	key, ok := wfs.posixLockKeyForInode(in.NodeId)
	if !ok {
		return fuse.EINVAL
	}
	if st := wfs.waitPosixPredecessor(cancel); st != fuse.OK {
		return st
	}
	ctx, done := posixLockContext(cancel)
	defer done()
	resp, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_GET_LK, wfs.posixRangeFromLkIn(in))
	if err != nil {
		glog.Warningf("routed GetLk %s: %v", key, err)
		return fuse.EIO
	}
	if resp.GetHasConflict() {
		c := resp.GetConflict()
		out.Lk.Start, out.Lk.End, out.Lk.Pid = c.GetStart(), c.GetEnd(), c.GetPid()
		out.Lk.Typ = posixLockTypeFromWire(c.GetType())
	} else {
		out.Lk.Typ = f_UNLCK
	}
	return fuse.OK
}

func (wfs *WFS) routedSetLk(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	key, ok := wfs.posixLockKeyForInode(in.NodeId)
	if !ok {
		return fuse.EINVAL
	}
	lk := wfs.posixRangeFromLkIn(in)
	if lk.Type == posixlock.Unlock {
		return wfs.routedUnlock(key, lk)
	}
	if st := wfs.waitPosixPredecessor(cancel); st != fuse.OK {
		return st
	}
	ctx, done := posixLockContext(cancel)
	defer done()
	return posixAwaitVerdict(cancel, func() (bool, bool, error) {
		granted, conflict, err := wfs.tryRoutedLockVerdict(ctx, key, in.NodeId, in.Fh, lk)
		if err != nil {
			glog.Warningf("routed SetLk %s: %v", key, err)
		}
		return granted, conflict, err
	})
}

// posixDeferralWait bounds how long a non-blocking lock waits for an owner
// filer that defers its verdict: one that just restarted (posixLockWarmup, 10s)
// or just took the key over from a filer it cannot reach (the ring's cooling
// window, 5s). A variable so tests can shorten it.
var posixDeferralWait = 15 * time.Second

// posixAwaitVerdict runs a non-blocking lock attempt until the owner filer
// decides it. A deferral (neither granted nor a conflict) means the owner
// cannot yet tell whether the range is free, not that it is held: answering
// EAGAIN would report a conflict that may not exist, and an application
// without a busy handler (SQLite before its busy_timeout is set) fails on it.
// So it retries with backoff until the owner grants (OK) or names a conflict
// (EAGAIN), the attempt errors (EIO), cancel fires (EINTR), or
// posixDeferralWait passes (EAGAIN).
func posixAwaitVerdict(cancel <-chan struct{}, try func() (granted, conflict bool, err error)) fuse.Status {
	deadline := time.Now().Add(posixDeferralWait)
	backoff := posixLockMinBackoff
	for {
		granted, conflict, err := try()
		switch {
		case err != nil:
			return fuse.EIO
		case granted:
			return fuse.OK
		case conflict || !time.Now().Before(deadline):
			return fuse.EAGAIN
		}
		timer := time.NewTimer(backoff + time.Duration(rand.Int64N(int64(backoff))))
		select {
		case <-cancel:
			timer.Stop()
			return fuse.EINTR
		case <-timer.C:
		}
		if backoff *= 2; backoff > posixLockMaxBackoff {
			backoff = posixLockMaxBackoff
		}
	}
}

// tryRoutedLock asks the key's owner filer for lk once and records a grant,
// holding the key's stripe so a re-assertion sees the grant or neither.
func (wfs *WFS) tryRoutedLock(ctx context.Context, key string, inode, fh uint64, lk posixlock.Range) (bool, error) {
	granted, _, err := wfs.tryRoutedLockVerdict(ctx, key, inode, fh, lk)
	return granted, err
}

// tryRoutedLockVerdict is tryRoutedLock that also tells a refusal naming a
// conflict from a deferred verdict (neither granted nor a conflict).
func (wfs *WFS) tryRoutedLockVerdict(ctx context.Context, key string, inode, fh uint64, lk posixlock.Range) (granted, conflict bool, err error) {
	mu := wfs.posixKeyMu.forKey(key)
	mu.RLock()
	defer mu.RUnlock()
	resp, err := wfs.tryPosixLock(ctx, key, lk)
	if err != nil {
		return false, false, err
	}
	if !resp.GetGranted() {
		return false, resp.GetHasConflict(), nil
	}
	wfs.recordPosixGrant(key, inode, lk)
	if lk.IsFlock {
		wfs.flockOpens.granted(inode, lk.Owner, fh)
	}
	return true, false, nil
}

func (wfs *WFS) routedSetLkw(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	key, ok := wfs.posixLockKeyForInode(in.NodeId)
	if !ok {
		return fuse.EINVAL
	}
	lk := wfs.posixRangeFromLkIn(in)
	if lk.Type == posixlock.Unlock {
		return wfs.routedUnlock(key, lk)
	}
	if st := wfs.waitPosixPredecessor(cancel); st != fuse.OK {
		return st
	}
	ctx, done := posixLockContext(cancel)
	defer done()
	wfs.routedLockWaiters.Add(1)
	defer wfs.routedLockWaiters.Add(-1)
	return posixPollAcquire(cancel, func() (bool, error) {
		return wfs.tryRoutedLock(ctx, key, in.NodeId, in.Fh, lk)
	})
}

// recordPosixGrant notes a newly granted lock: the flush hint (fcntl only) and
// the own-lock mirror, which the keepalive re-asserts to the key's owner so the
// lease is renewed and the owner can rebuild after a takeover or restart.
func (wfs *WFS) recordPosixGrant(key string, inode uint64, lk posixlock.Range) {
	if !lk.IsFlock {
		wfs.posixHint.add(inode, lk.Owner)
	}
	wfs.posixOwn.Track(key, lk)
}

func (wfs *WFS) routedUnlock(key string, lk posixlock.Range) fuse.Status {
	mu := wfs.posixKeyMu.forKey(key)
	mu.RLock()
	defer mu.RUnlock()
	// Drop the range from the mirror first so a keepalive re-assertion can't
	// resurrect it; if the RPC below fails, the next re-assertion reconciles the
	// owner to this (released) state anyway.
	wfs.posixOwn.Unlock(key, lk)
	// A release must complete even if the syscall was interrupted; cancelling it
	// would leak the lock on the owner filer. Bound it so a stuck filer can't
	// hang close() forever.
	ctx, cancel := context.WithTimeout(context.Background(), posixLockReleaseTimeout)
	defer cancel()
	if _, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_UNLOCK, lk); err != nil {
		glog.Warningf("routed unlock %s: %v", key, err)
		return fuse.EIO
	}
	return fuse.OK
}

// posixPollAcquire retries try with capped, jittered backoff until it is granted,
// the cancel channel fires (EINTR), or try errors (EIO). This is the client-side
// stand-in for a server-side wait queue.
func posixPollAcquire(cancel <-chan struct{}, try func() (bool, error)) fuse.Status {
	backoff := posixLockMinBackoff
	for {
		select {
		case <-cancel:
			return fuse.EINTR
		default:
		}
		granted, err := try()
		if err != nil {
			return fuse.EIO
		}
		if granted {
			return fuse.OK
		}
		timer := time.NewTimer(backoff + time.Duration(rand.Int64N(int64(backoff))))
		select {
		case <-cancel:
			timer.Stop()
			return fuse.EINTR
		case <-timer.C:
		}
		if backoff < posixLockMaxBackoff {
			if backoff *= 2; backoff > posixLockMaxBackoff {
				backoff = posixLockMaxBackoff
			}
		}
	}
}

func (wfs *WFS) routedReleasePosixOwner(inode, owner uint64) bool {
	if !wfs.posixHint.has(inode, owner) {
		return true
	}
	key, ok := wfs.posixLockKeyForInode(inode)
	if !ok {
		return false
	}
	mu := wfs.posixKeyMu.forKey(key)
	mu.RLock()
	defer mu.RUnlock()
	wfs.posixOwn.ReleasePosixOwner(key, posixlock.Session{Sid: wfs.posixSid}, owner)
	ctx, cancel := context.WithTimeout(context.Background(), posixLockReleaseTimeout)
	defer cancel()
	if _, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_RELEASE_POSIX_OWNER, posixlock.Range{Sid: wfs.posixSid, Owner: owner}); err != nil {
		// Keep the hint so a later flush retries the release; dropping it on a
		// transient failure would strand the lock until the owner filer's
		// session-lease reaping expires it.
		glog.Warningf("routed release posix owner %s: %v", key, err)
		return false
	}
	wfs.posixHint.drop(inode, owner)
	return true
}

func (wfs *WFS) routedReleaseFlockOwner(inode, owner, fh uint64) {
	key, ok := wfs.posixLockKeyForInode(inode)
	if !ok {
		return
	}
	// Exclusive: a flock granted to a later open under the same owner is
	// recorded either before the check below or after the release is done.
	mu := wfs.posixKeyMu.forKey(key)
	mu.Lock()
	defer mu.Unlock()
	if !wfs.flockOpens.released(inode, owner, fh) {
		return
	}
	wfs.posixOwn.ReleaseFlockOwner(key, posixlock.Session{Sid: wfs.posixSid}, owner)
	ctx, cancel := context.WithTimeout(context.Background(), posixLockReleaseTimeout)
	defer cancel()
	if _, err := wfs.callPosixLock(ctx, key, filer_pb.PosixLockOp_RELEASE_FLOCK_OWNER, posixlock.Range{Sid: wfs.posixSid, Owner: owner}); err != nil {
		glog.Warningf("routed release flock owner %s: %v", key, err)
	}
}

// crossMountLocks reports whether advisory locks are routed to the inode's owner
// filer rather than served from the per-mount local table. It tracks -dlm: lock
// coordination rides the same switch as whole-file write coordination, and is
// off under writeback cache (which implies single-writer, so lockClient is nil).
func (wfs *WFS) crossMountLocks() bool {
	return wfs.lockClient != nil
}

// releasePosixOwner / releaseFlockOwner / hasPosixOwner dispatch to the routed
// authority or the local table based on crossMountLocks, keeping the Flush and
// Release call sites flag-agnostic.

// releasePosixOwner reports whether the owner's locks were released. A false
// return means a routed release failed and the close-time owner records must
// be kept so a later Flush or the final Release retries instead of stranding
// a live lock on the owner filer.
func (wfs *WFS) releasePosixOwner(inode, owner uint64) bool {
	if wfs.crossMountLocks() {
		return wfs.routedReleasePosixOwner(inode, owner)
	}
	wfs.posixLocks.ReleasePosixOwner(inode, owner)
	return true
}

func (wfs *WFS) releaseFlockOwner(inode, owner, fh uint64) {
	if wfs.crossMountLocks() {
		wfs.routedReleaseFlockOwner(inode, owner, fh)
		return
	}
	wfs.posixLocks.ReleaseFlockOwner(inode, owner, fh)
}

func (wfs *WFS) hasPosixOwner(inode, owner uint64) bool {
	if wfs.crossMountLocks() {
		return owner != 0 && wfs.posixHint.has(inode, owner)
	}
	return wfs.posixLocks.HasPosixOwner(inode, owner)
}

// callPosixReassert sends the mount's held locks on key to the key's current
// owner filer as a KEEP_ALIVE, which renews the lease and lets the owner rebuild
// its in-memory state after a takeover or restart. It returns a lock another
// session now holds in place of one of this mount's, or nil; filers that do not
// report losses always return nil.
func (wfs *WFS) callPosixReassert(ctx context.Context, key string, locks []posixlock.Range) (lost *filer_pb.PosixLockRange, err error) {
	pbLocks := make([]*filer_pb.PosixLockRange, 0, len(locks))
	for _, l := range locks {
		pbLocks = append(pbLocks, &filer_pb.PosixLockRange{
			Start: l.Start, End: l.End, Type: l.Type,
			Sid: l.Sid, Owner: l.Owner, Pid: l.Pid, IsFlock: l.IsFlock,
		})
	}
	err = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, e := client.PosixLock(ctx, &filer_pb.PosixLockRequest{
			Key:   key,
			Op:    filer_pb.PosixLockOp_KEEP_ALIVE,
			Lock:  &filer_pb.PosixLockRange{Sid: wfs.posixSid},
			Locks: pbLocks,
		})
		if e == nil && resp.GetHasConflict() {
			lost = resp.GetConflict()
		}
		return e
	})
	return lost, err
}

// notePosixLockLoss warns once when a re-assertion finds that another session
// holds a lock this mount still believes it holds on key, typically after the
// mount's lease lapsed, and forgets the loss once a re-assertion succeeds. The
// application is not told: POSIX has no signal for a lost lock. It reports
// whether it warned.
func (wfs *WFS) notePosixLockLoss(key string, lost *filer_pb.PosixLockRange) bool {
	if lost == nil {
		wfs.posixLostKeys.Delete(key)
		return false
	}
	if _, warned := wfs.posixLostKeys.LoadOrStore(key, struct{}{}); warned {
		return false
	}
	glog.Warningf("posix lock on %s lost: another session holds [%d, %d]; this mount's application may still believe it holds the lock", key, lost.GetStart(), lost.GetEnd())
	return true
}

// posixKeepaliveConcurrency bounds the parallel keepalive RPCs per tick. A mount
// holding locks on many inodes must renew every lease well within the filer TTL;
// dispatching them concurrently keeps the round trip from scaling with lock count.
const posixKeepaliveConcurrency = 32

// loopRenewPosixLeases re-asserts this mount's held locks to the owner filer of
// every key, which renews the session lease and rebuilds the owner's state after
// a ring change or owner restart. A dead mount stops re-asserting and the owners'
// sweepers reclaim its locks after the TTL.
func (wfs *WFS) loopRenewPosixLeases() {
	ticker := time.NewTicker(posixKeepaliveInterval)
	defer ticker.Stop()
	for range ticker.C {
		wfs.renewPosixLeases()
	}
}

// renewPosixLeases re-asserts every key's held locks once.
func (wfs *WFS) renewPosixLeases() {
	held := wfs.posixOwn.Snapshot()
	var wg sync.WaitGroup
	sem := make(chan struct{}, posixKeepaliveConcurrency)
	for key := range held {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			wfs.reassertPosixKey(key)
		}()
	}
	wg.Wait()
	// Forget losses on keys this mount no longer holds locks on.
	wfs.posixLostKeys.Range(func(key, _ any) bool {
		if _, stillHeld := held[key.(string)]; !stillHeld {
			wfs.posixLostKeys.Delete(key)
		}
		return true
	})
}

// reassertPosixKey re-asserts this mount's locks on key as they are now, with
// no lock call on key in flight, see posixKeyStripes.
func (wfs *WFS) reassertPosixKey(key string) {
	mu := wfs.posixKeyMu.forKey(key)
	mu.Lock()
	defer mu.Unlock()
	locks := wfs.posixOwn.KeyLocks(key)
	if len(locks) == 0 {
		return
	}
	// Bound each re-assertion so a stuck filer can't block the tick, which
	// would let other keys' leases expire and get reaped.
	ctx, cancel := context.WithTimeout(context.Background(), posixLockReleaseTimeout)
	defer cancel()
	lost, err := wfs.callPosixReassert(ctx, key, locks)
	if err != nil {
		glog.V(2).Infof("posix reassert %s: %v", key, err)
		return
	}
	wfs.notePosixLockLoss(key, lost)
}
