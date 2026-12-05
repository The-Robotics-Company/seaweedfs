package mount

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// posixOwnerFiler arbitrates routed locks with a real posixlock.Manager, as an
// owner filer does. Once armed, a re-assertion waits on gate after announcing
// itself on arrived.
type posixOwnerFiler struct {
	fakeFilerServer
	locks   *posixlock.Manager
	mu      sync.Mutex
	arrived chan struct{}
	gate    chan struct{}
	// releaseArrived and releaseGate hold back a RELEASE_FLOCK_OWNER the same way.
	releaseArrived chan struct{}
	releaseGate    chan struct{}
}

func pbToPosixRange(l *filer_pb.PosixLockRange) posixlock.Range {
	return posixlock.Range{Start: l.GetStart(), End: l.GetEnd(), Type: l.GetType(), Sid: l.GetSid(), Owner: l.GetOwner(), Pid: l.GetPid(), IsFlock: l.GetIsFlock()}
}

func (s *posixOwnerFiler) PosixLock(ctx context.Context, req *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	lk := pbToPosixRange(req.GetLock())
	resp := &filer_pb.PosixLockResponse{}
	switch req.Op {
	case filer_pb.PosixLockOp_TRY_LOCK:
		_, granted, err := s.locks.TryLock(req.Key, lk, posixlock.Lease{})
		if err != nil {
			return nil, err
		}
		resp.Granted = granted
	case filer_pb.PosixLockOp_UNLOCK:
		s.locks.Unlock(req.Key, lk)
	case filer_pb.PosixLockOp_RELEASE_FLOCK_OWNER:
		s.mu.Lock()
		arrived, gate := s.releaseArrived, s.releaseGate
		s.releaseArrived = nil
		s.mu.Unlock()
		if arrived != nil {
			close(arrived)
			<-gate
		}
		s.locks.ReleaseFlockOwner(req.Key, posixlock.Session{Sid: lk.Sid}, lk.Owner)
	case filer_pb.PosixLockOp_KEEP_ALIVE:
		s.mu.Lock()
		arrived, gate := s.arrived, s.gate
		s.arrived = nil
		s.mu.Unlock()
		if arrived != nil {
			close(arrived)
			<-gate
		}
		var held []posixlock.Range
		for _, l := range req.Locks {
			held = append(held, pbToPosixRange(l))
		}
		s.locks.Reassert(req.Key, posixlock.Session{Sid: lk.Sid}, held, posixlock.Lease{})
	}
	return resp, nil
}

// A keepalive re-asserts the flock one process of this mount holds while that
// process unlocks and a second process of the mount takes the lock. The owner
// filer must not end up granting the lock to both: the re-assertion is ordered
// before or after those calls, never built from a mirror they changed since.
func TestPosixReassertDoesNotUndoLaterLockCalls(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	filer := &posixOwnerFiler{locks: posixlock.NewManager()}
	startFakeFiler(t, wfs, filer)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.posixSid = 7
	wfs.posixOwn = posixlock.NewManager()
	wfs.posixHint = newPosixLockHint()

	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	flock := func(owner uint64, typ uint32) fuse.Status {
		in := &fuse.LkIn{Owner: owner, LkFlags: fuse.FUSE_LK_FLOCK}
		in.NodeId = inode
		in.Lk = fuse.FileLock{Start: 0, End: 1<<63 - 1, Typ: typ}
		return wfs.SetLk(nil, in)
	}
	const a, b = 1, 2
	if st := flock(a, syscall.F_WRLCK); st != fuse.OK {
		t.Fatalf("first process: %v", st)
	}

	filer.mu.Lock()
	filer.arrived, filer.gate = make(chan struct{}), make(chan struct{})
	arrived, gate := filer.arrived, filer.gate
	filer.mu.Unlock()
	renewed := make(chan struct{})
	go func() { wfs.renewPosixLeases(); close(renewed) }()
	<-arrived

	handed := make(chan fuse.Status, 1)
	go func() {
		if st := flock(a, syscall.F_UNLCK); st != fuse.OK {
			handed <- st
			return
		}
		handed <- flock(b, syscall.F_WRLCK)
	}()
	time.Sleep(100 * time.Millisecond) // the unlock and the second lock reach the filer if nothing holds them back
	close(gate)
	<-renewed
	if st := <-handed; st != fuse.OK {
		t.Fatalf("second process: %v", st)
	}

	if st := flock(a, syscall.F_WRLCK); st != fuse.EAGAIN {
		t.Fatalf("first process locking again while the second holds the lock: %v, want EAGAIN", st)
	}
}
