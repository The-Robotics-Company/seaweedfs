package mount

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// deferringLockFiler answers TRY_LOCK as an owner filer in warm-up or in a
// ring change's cooling window does, deferring its verdict a number of times,
// and then grants or reports a conflict.
type deferringLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	defers   int32
	conflict bool
	tries    atomic.Int32
}

func (f *deferringLockFiler) PosixLock(_ context.Context, req *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	if req.Op != filer_pb.PosixLockOp_TRY_LOCK {
		return &filer_pb.PosixLockResponse{}, nil
	}
	if f.tries.Add(1) <= f.defers {
		return &filer_pb.PosixLockResponse{}, nil // deferred: neither granted nor a conflict
	}
	if f.conflict {
		return &filer_pb.PosixLockResponse{HasConflict: true, Conflict: &filer_pb.PosixLockRange{Start: 0, End: 0, Type: posixlock.Write, Sid: 9, Owner: 1, Pid: 5}}, nil
	}
	return &filer_pb.PosixLockResponse{Granted: true}, nil
}

func deferralTestMount(t *testing.T, fake *deferringLockFiler) *WFS {
	t.Helper()
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.posixSid = 1
	wfs.posixHint = newPosixLockHint()
	wfs.posixOwn = posixlock.NewManager()
	return wfs
}

// SQLite's first lock on a database, F_SETLK for a read lock on its SHARED
// range, taken by "PRAGMA journal_mode=wal" before any busy_timeout is set.
func sharedLockIn() *fuse.LkIn {
	return &fuse.LkIn{
		InHeader: fuse.InHeader{NodeId: 1},
		Owner:    7,
		Lk:       fuse.FileLock{Start: 2, End: 511, Typ: f_RDLCK, Pid: 42},
	}
}

// The failure seen in qual-repro-sqlite on rc5: the filer owning a database's
// lock was killed, its successor deferred the verdict for the cooling window,
// and the writer starting then got EAGAIN on a free lock; with no busy
// handler set yet, SQLite failed with "database is locked". A deferral is not
// a conflict: a non-blocking lock waits for the verdict.
func TestRoutedSetLkWaitsOutDeferral(t *testing.T) {
	fake := &deferringLockFiler{defers: 3}
	wfs := deferralTestMount(t, fake)
	if st := wfs.SetLk(nil, sharedLockIn()); st != fuse.OK {
		t.Fatalf("SetLk while the owner filer deferred %d times: %v, want OK", fake.defers, st)
	}
	if got := fake.tries.Load(); got != fake.defers+1 {
		t.Fatalf("got %d attempts, want %d", got, fake.defers+1)
	}
	if !wfs.posixHint.has(1, 7) {
		t.Fatal("the grant was not recorded")
	}
}

// A conflict is still EAGAIN at once, deferred or not.
func TestRoutedSetLkConflictAfterDeferral(t *testing.T) {
	fake := &deferringLockFiler{defers: 1, conflict: true}
	wfs := deferralTestMount(t, fake)
	if st := wfs.SetLk(nil, sharedLockIn()); st != fuse.EAGAIN {
		t.Fatalf("SetLk on a held range: %v, want EAGAIN", st)
	}
	if got := fake.tries.Load(); got != 2 {
		t.Fatalf("got %d attempts, want 2", got)
	}
}

// An owner that keeps deferring is given up on after posixDeferralWait.
func TestRoutedSetLkDeferralBounded(t *testing.T) {
	defer func(w time.Duration) { posixDeferralWait = w }(posixDeferralWait)
	posixDeferralWait = 300 * time.Millisecond
	fake := &deferringLockFiler{defers: 1 << 30}
	wfs := deferralTestMount(t, fake)
	started := time.Now()
	if st := wfs.SetLk(nil, sharedLockIn()); st != fuse.EAGAIN {
		t.Fatalf("SetLk against an owner that never decides: %v, want EAGAIN", st)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("gave up after %v, want about %v", elapsed, posixDeferralWait)
	}
}

// An interrupt ends the wait.
func TestRoutedSetLkDeferralInterrupted(t *testing.T) {
	fake := &deferringLockFiler{defers: 1 << 30}
	wfs := deferralTestMount(t, fake)
	cancel := make(chan struct{})
	time.AfterFunc(200*time.Millisecond, func() { close(cancel) })
	if st := wfs.SetLk(cancel, sharedLockIn()); st != fuse.EINTR {
		t.Fatalf("interrupted SetLk: %v, want EINTR", st)
	}
}
