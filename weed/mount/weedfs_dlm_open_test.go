package mount

import (
	"context"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// dlmOpenFiler serves lookups and a real lock manager; the first
// DistributedLock call waits on gate, so a second open can race it.
type dlmOpenFiler struct {
	fakeFilerServer
	lm        *lock_manager.LockManager
	lockCalls atomic.Int32
	firstLock chan struct{}
	gate      chan struct{}
}

func (s *dlmOpenFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	if s.lockCalls.Add(1) == 1 {
		close(s.firstLock)
		<-s.gate
	}
	resp := &filer_pb.LockResponse{}
	expiredAtNs := time.Now().Add(time.Duration(req.SecondsToLock) * time.Second).UnixNano()
	var err error
	resp.LockOwner, resp.RenewToken, resp.Generation, _, _, err = s.lm.Lock(req.Name, expiredAtNs, req.RenewToken, req.Owner)
	if err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

func (s *dlmOpenFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	resp := &filer_pb.UnlockResponse{}
	if _, err := s.lm.Unlock(req.Name, req.RenewToken); err != nil {
		resp.Error = err.Error()
	}
	return resp, nil
}

// Two write opens of one file on one mount race to take its distributed lock.
// They share the handle and the mount's lock: the second must reuse the
// first's acquisition, not wait on the mount's own lock, which the handle
// keeps until its last open, the waiting one, closes.
func TestConcurrentWriteOpensShareDLM(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	filer := &dlmOpenFiler{lm: lock_manager.NewLockManager(), firstLock: make(chan struct{}), gate: make(chan struct{})}
	startFakeFiler(t, wfs, filer)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.lockClient.SetRing([]pb.ServerAddress{wfs.option.FilerAddresses[0]}, 1)

	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	type opened struct {
		fh     *FileHandle
		openFh FileHandleId
		status fuse.Status
	}
	results := make(chan opened, 2)
	var wg sync.WaitGroup
	open := func() {
		defer wg.Done()
		fh, openFh, status := wfs.AcquireHandle(context.Background(), inode, syscall.O_RDWR, 0, 0)
		results <- opened{fh, openFh, status}
	}
	wg.Add(2)
	go open()
	<-filer.firstLock
	go open()
	// Let the second open reach the lock while the first one's grant is held back.
	time.Sleep(200 * time.Millisecond)
	close(filer.gate)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("a concurrent write open is stuck on the mount's own lock (%d lock calls)", filer.lockCalls.Load())
	}
	close(results)
	var handles []opened
	for r := range results {
		if r.status != fuse.OK {
			t.Fatalf("open: %v", r.status)
		}
		handles = append(handles, r)
	}
	if handles[0].fh != handles[1].fh || handles[0].fh.dlmLock == nil {
		t.Fatalf("opens got handles %p and %p, lock %v; want one handle holding the lock", handles[0].fh, handles[1].fh, handles[0].fh.dlmLock)
	}
	if n := filer.lockCalls.Load(); n != 1 {
		t.Errorf("lock calls = %d, want 1", n)
	}
	for _, h := range handles {
		wfs.ReleaseHandle(h.openFh)
	}
	if owner, err := filer.lm.GetLockOwner("/dir/file"); err == nil {
		t.Errorf("lock still held by %q after the last close", owner)
	}
}

// A write open waiting for another mount's distributed lock, and one queued
// behind it on the same handle, each end with EINTR when interrupted, so a
// process blocked in open stays killable.
func TestWriteOpenWaitingForDLMHonorsInterrupt(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	filer := &dlmOpenFiler{lm: lock_manager.NewLockManager(), firstLock: make(chan struct{}), gate: make(chan struct{})}
	close(filer.gate)
	if _, _, _, _, _, err := filer.lm.Lock("/dir/file", time.Now().Add(time.Hour).UnixNano(), "", "mount-other"); err != nil {
		t.Fatal(err)
	}
	startFakeFiler(t, wfs, filer)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.lockClient.SetRing([]pb.ServerAddress{wfs.option.FilerAddresses[0]}, 1)

	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	open := func(ctx context.Context) <-chan fuse.Status {
		done := make(chan fuse.Status, 1)
		go func() {
			_, _, status := wfs.AcquireHandle(ctx, inode, syscall.O_RDWR, 0, 0)
			done <- status
		}()
		return done
	}
	expectEINTR := func(name string, done <-chan fuse.Status) {
		t.Helper()
		select {
		case status := <-done:
			if status != fuse.EINTR {
				t.Fatalf("%s: interrupted open = %v, want EINTR", name, status)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: interrupted open still waiting for the lock", name)
		}
	}

	waitingCtx, interruptWaiting := context.WithCancel(context.Background())
	defer interruptWaiting()
	waiting := open(waitingCtx)
	<-filer.firstLock
	queuedCtx, interruptQueued := context.WithCancel(context.Background())
	defer interruptQueued()
	queued := open(queuedCtx)
	time.Sleep(200 * time.Millisecond)

	interruptQueued()
	expectEINTR("queued open", queued)
	interruptWaiting()
	expectEINTR("waiting open", waiting)
	if _, found := wfs.fhMap.FindFileHandle(inode); found {
		t.Error("interrupted opens left the handle open")
	}
}
