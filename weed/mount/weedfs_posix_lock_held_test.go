package mount

import (
	"context"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type posixRecordingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu   sync.Mutex
	reqs []*filer_pb.PosixLockRequest
}

func (f *posixRecordingFiler) PosixLock(_ context.Context, req *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	return &filer_pb.PosixLockResponse{Granted: true}, nil
}

// A lock request carries the locks its owner already holds on the key, so a
// fresh owner filer can grant a downgrade at once instead of deferring it.
func TestTryPosixLockSendsOwnersHeldLocks(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.posixOwn = posixlock.NewManager()
	fake := &posixRecordingFiler{}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}

	const key = posixLockKeyPrefix + "/db"
	exclusive := posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 1, Owner: 7, Pid: 3}
	wfs.posixOwn.Track(key, exclusive)
	wfs.posixOwn.Track(key, posixlock.Range{Start: 0, End: 99, Type: posixlock.Read, Sid: 1, Owner: 8, Pid: 4})      // another owner
	wfs.posixOwn.Track(key+"2", posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 1, Owner: 7, Pid: 3}) // another key

	shared := exclusive
	shared.Type = posixlock.Read
	if _, err := wfs.tryPosixLock(context.Background(), key, shared); err != nil {
		t.Fatalf("tryPosixLock: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(fake.reqs))
	}
	req := fake.reqs[0]
	if req.Op != filer_pb.PosixLockOp_TRY_LOCK || len(req.Locks) != 1 {
		t.Fatalf("request %v carries %d held locks, want the owner's 1", req.Op, len(req.Locks))
	}
	if l := req.Locks[0]; l.Owner != 7 || l.Type != posixlock.Write || l.Start != 0 || l.End != 99 {
		t.Fatalf("held lock sent = %+v, want the owner's write lock [0, 99]", l)
	}
}
