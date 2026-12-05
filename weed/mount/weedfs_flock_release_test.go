package mount

import (
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The kernel names a flock owner by its open file description's address and
// sends a closed description's RELEASE in the background. A new open that
// reuses the address can take a flock under the same owner before the old
// RELEASE arrives; that RELEASE must not drop the new open's lock, or a third
// open gets the lock while the second still holds it.
func TestStaleFlockReleaseKeepsReusedOwnersLock(t *testing.T) {
	for _, routed := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "routed"}[routed], func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.posixLocks = NewPosixLockTable()
			if routed {
				startFakeFiler(t, wfs, &posixOwnerFiler{locks: posixlock.NewManager()})
				wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
				wfs.posixSid = 7
				wfs.posixOwn = posixlock.NewManager()
				wfs.posixHint = newPosixLockHint()
			}
			inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
			flock := func(fh, owner uint64, typ uint32) fuse.Status {
				in := &fuse.LkIn{Fh: fh, Owner: owner, LkFlags: fuse.FUSE_LK_FLOCK}
				in.NodeId = inode
				in.Lk = fuse.FileLock{Start: 0, End: 1<<63 - 1, Typ: typ}
				return wfs.SetLk(nil, in)
			}
			const reused, other = 0xa1, 0xb2
			if st := flock(1, reused, syscall.F_WRLCK); st != fuse.OK {
				t.Fatalf("first open: %v", st)
			}
			if st := flock(1, reused, syscall.F_UNLCK); st != fuse.OK {
				t.Fatalf("first open unlock: %v", st)
			}
			// The first open is closed; its RELEASE is still queued when a
			// second open, at the same address, locks.
			if st := flock(2, reused, syscall.F_WRLCK); st != fuse.OK {
				t.Fatalf("second open: %v", st)
			}
			release := &fuse.ReleaseIn{Fh: 1, ReleaseFlags: fuse.FUSE_RELEASE_FLOCK_UNLOCK, LockOwner: reused}
			release.NodeId = inode
			wfs.Release(nil, release)
			if st := flock(3, other, syscall.F_WRLCK); st != fuse.EAGAIN {
				t.Fatalf("third open while the second holds the flock: %v, want EAGAIN", st)
			}
			// The second open's own RELEASE still drops its lock.
			release = &fuse.ReleaseIn{Fh: 2, ReleaseFlags: fuse.FUSE_RELEASE_FLOCK_UNLOCK, LockOwner: reused}
			release.NodeId = inode
			wfs.Release(nil, release)
			if st := flock(3, other, syscall.F_WRLCK); st != fuse.OK {
				t.Fatalf("third open after the second closed: %v", st)
			}
		})
	}
}

// The stale RELEASE and the new open's lock race inside the mount: the open's
// grant must not reach the owner filer between the RELEASE's check of which
// open took the owner's flock and the release itself.
func TestStaleFlockReleaseRacingReusedOwnersLock(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	filer := &posixOwnerFiler{locks: posixlock.NewManager()}
	startFakeFiler(t, wfs, filer)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.posixSid = 7
	wfs.posixOwn = posixlock.NewManager()
	wfs.posixHint = newPosixLockHint()
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	flock := func(fh, owner uint64, typ uint32) fuse.Status {
		in := &fuse.LkIn{Fh: fh, Owner: owner, LkFlags: fuse.FUSE_LK_FLOCK}
		in.NodeId = inode
		in.Lk = fuse.FileLock{Start: 0, End: 1<<63 - 1, Typ: typ}
		return wfs.SetLk(nil, in)
	}
	const reused, other = 0xa1, 0xb2
	if st := flock(1, reused, syscall.F_WRLCK); st != fuse.OK {
		t.Fatalf("first open: %v", st)
	}
	if st := flock(1, reused, syscall.F_UNLCK); st != fuse.OK {
		t.Fatalf("first open unlock: %v", st)
	}

	filer.mu.Lock()
	filer.releaseArrived, filer.releaseGate = make(chan struct{}), make(chan struct{})
	arrived, gate := filer.releaseArrived, filer.releaseGate
	filer.mu.Unlock()
	released := make(chan struct{})
	go func() {
		release := &fuse.ReleaseIn{Fh: 1, ReleaseFlags: fuse.FUSE_RELEASE_FLOCK_UNLOCK, LockOwner: reused}
		release.NodeId = inode
		wfs.Release(nil, release)
		close(released)
	}()
	<-arrived
	locked := make(chan fuse.Status, 1)
	go func() { locked <- flock(2, reused, syscall.F_WRLCK) }()
	time.Sleep(100 * time.Millisecond) // the second open's lock reaches the filer if nothing holds it back
	close(gate)
	<-released
	if st := <-locked; st != fuse.OK {
		t.Fatalf("second open: %v", st)
	}
	if st := flock(3, other, syscall.F_WRLCK); st != fuse.EAGAIN {
		t.Fatalf("third open while the second holds the flock: %v, want EAGAIN", st)
	}
}
