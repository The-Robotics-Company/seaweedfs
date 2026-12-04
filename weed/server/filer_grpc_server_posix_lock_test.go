package weed_server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func newPosixTestServer(t *testing.T) *FilerServer {
	fs, _ := newTxnTestServer(t, nil)
	fs.posixLocks = posixlock.NewManager()
	return fs
}

func pbLock(start, end uint64, typ uint32, sid, owner uint64, pid uint32, flock bool) *filer_pb.PosixLockRange {
	return &filer_pb.PosixLockRange{Start: start, End: end, Type: typ, Sid: sid, Owner: owner, Pid: pid, IsFlock: flock}
}

func posixOp(t *testing.T, fs *FilerServer, op filer_pb.PosixLockOp, lk *filer_pb.PosixLockRange) *filer_pb.PosixLockResponse {
	t.Helper()
	resp, err := fs.PosixLock(context.Background(), &filer_pb.PosixLockRequest{Key: "s3.fuse.lock:/x", Op: op, Lock: lk})
	if err != nil {
		t.Fatalf("PosixLock op=%v: %v", op, err)
	}
	return resp
}

func TestPosixLockGrantAndConflict(t *testing.T) {
	fs := newPosixTestServer(t)

	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false)); !r.Granted {
		t.Fatal("first lock should be granted")
	}
	// Conflicting writer from another session: rejected, conflict reported.
	r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(50, 149, posixlock.Write, 2, 1, 8, false))
	if r.Granted {
		t.Fatal("overlapping lock from another session should conflict")
	}
	if !r.HasConflict || r.Conflict.GetPid() != 7 || r.Conflict.GetStart() != 0 || r.Conflict.GetEnd() != 99 {
		t.Fatalf("conflict not reported correctly: %+v", r.Conflict)
	}
}

func TestPosixLockUnlockThenReacquire(t *testing.T) {
	fs := newPosixTestServer(t)
	posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false))
	posixOp(t, fs, filer_pb.PosixLockOp_UNLOCK, pbLock(0, 99, posixlock.Unlock, 1, 1, 7, false))
	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 2, 1, 8, false)); !r.Granted {
		t.Fatal("lock should be grantable after the holder unlocked")
	}
}

func TestPosixLockGetLk(t *testing.T) {
	fs := newPosixTestServer(t)
	posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(10, 50, posixlock.Write, 1, 1, 7, false))

	r := posixOp(t, fs, filer_pb.PosixLockOp_GET_LK, pbLock(30, 70, posixlock.Read, 2, 1, 8, false))
	if !r.HasConflict || r.Conflict.GetPid() != 7 {
		t.Fatalf("GET_LK should report the holder, got %+v", r)
	}
	// No conflict for the same owner.
	r = posixOp(t, fs, filer_pb.PosixLockOp_GET_LK, pbLock(30, 70, posixlock.Read, 1, 1, 7, false))
	if r.HasConflict {
		t.Fatal("an owner should not conflict with itself")
	}
}

func TestPosixLockReleasePosixOwnerKeepsFlock(t *testing.T) {
	fs := newPosixTestServer(t)
	posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false))
	posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 1<<63, posixlock.Write, 1, 1, 7, true))

	posixOp(t, fs, filer_pb.PosixLockOp_RELEASE_POSIX_OWNER, pbLock(0, 0, posixlock.Unlock, 1, 1, 7, false))

	// fcntl gone, flock remains.
	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 2, 1, 8, false)); !r.Granted {
		t.Fatal("fcntl lock should be gone after RELEASE_POSIX_OWNER")
	}
	if r := posixOp(t, fs, filer_pb.PosixLockOp_GET_LK, pbLock(0, 10, posixlock.Write, 3, 3, 9, true)); !r.HasConflict {
		t.Fatal("flock lock should survive RELEASE_POSIX_OWNER")
	}
}

func TestPosixLockKeepAlive(t *testing.T) {
	fs := newPosixTestServer(t)
	resp, err := fs.PosixLock(context.Background(), &filer_pb.PosixLockRequest{
		Key: "s3.fuse.lock:/x", Op: filer_pb.PosixLockOp_KEEP_ALIVE,
		Lock: pbLock(0, 0, posixlock.Unlock, 7, 0, 0, false),
	})
	if err != nil || resp == nil {
		t.Fatalf("keep_alive should succeed: err=%v", err)
	}
	// A renewed session that goes stale is reaped; a never-renewed one is not.
	fs.posixLocks.TryLock("s3.fuse.lock:/x", posixlock.Range{Start: 0, End: 9, Type: posixlock.Write, Sid: 7, Owner: 1}, posixlock.Lease{})
	if reaped := fs.posixLocks.ReapExpired(0); len(reaped) != 1 || reaped[0] != 7 {
		t.Fatalf("renewed session 7 should be reapable at ttl=0, got %v", reaped)
	}
}

// A request whose key is owned by another filer is forwarded to it; the owner
// applies it and the sender does not. The owner's ring points back at the bogus
// sender, so without is_moved on the forwarded hop it would re-forward and fail.
func TestPosixLockForwardsToOwner(t *testing.T) {
	const key = "s3.fuse.lock:/x"
	owner := newPosixTestServer(t)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	ownerAddr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), port)
	sender := pb.ServerAddress("127.0.0.1:1")

	withRing(owner, ownerAddr, sender)
	owner.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, owner)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	self := newPosixTestServer(t)
	withRing(self, sender, ownerAddr)
	self.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := self.PosixLock(ctx, &filer_pb.PosixLockRequest{
		Key: key, Op: filer_pb.PosixLockOp_TRY_LOCK,
		Lock: pbLock(0, 99, posixlock.Write, 1, 1, 7, false),
	})
	if err != nil || !resp.GetGranted() {
		t.Fatalf("forwarded TRY_LOCK: err=%v granted=%v", err, resp.GetGranted())
	}

	// The lock landed on the owner: a conflicting acquire there is rejected.
	if _, granted, _ := owner.posixLocks.TryLock(key, posixlock.Range{Start: 50, End: 149, Type: posixlock.Write, Sid: 2, Owner: 1}, posixlock.Lease{}); granted {
		t.Fatal("owner should hold the forwarded lock")
	}
	// The sender did not apply locally.
	if _, granted, _ := self.posixLocks.TryLock(key, posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 9, Owner: 9}, posixlock.Lease{}); !granted {
		t.Fatal("sender must forward, not apply locally")
	}
}

func TestPosixLockWarmupDefersGrants(t *testing.T) {
	fs := newPosixTestServer(t)
	fs.posixLockReadyAt.Store(time.Now().UnixNano()) // warming up

	// A would-be grant is deferred (not granted, no conflict) so the client retries.
	r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false))
	if r.Granted {
		t.Fatal("grant should be deferred during warm-up")
	}
	if r.HasConflict {
		t.Fatalf("deferred grant should report no conflict, got %+v", r.Conflict)
	}

	// A lock the owner already knows about is still reported as a conflict.
	fs.posixLocks.TryLock("s3.fuse.lock:/x", posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 9, Owner: 1, Pid: 5}, posixlock.Lease{})
	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(50, 60, posixlock.Write, 1, 1, 7, false)); r.Granted || !r.HasConflict {
		t.Fatalf("known conflict should be reported during warm-up: %+v", r)
	}

	// After warm-up, grants resume.
	posixOp(t, fs, filer_pb.PosixLockOp_UNLOCK, pbLock(0, 99, posixlock.Unlock, 9, 1, 5, false))
	fs.posixLockReadyAt.Store(time.Now().Add(-2 * posixLockWarmup).UnixNano())
	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false)); !r.Granted {
		t.Fatal("grant should succeed after warm-up")
	}
}

// A fresh owner defers grants it cannot confirm, but a request that only
// narrows or downgrades its owner's own locks must not wait: SQLite fails a
// refused EXCLUSIVE-to-SHARED downgrade with SQLITE_IOERR_RDLOCK.
func TestPosixLockWarmupGrantsOwnDowngrade(t *testing.T) {
	const key = "s3.fuse.lock:/x"
	try := func(fs *FilerServer, lk *filer_pb.PosixLockRange, held ...*filer_pb.PosixLockRange) *filer_pb.PosixLockResponse {
		t.Helper()
		resp, err := fs.PosixLock(context.Background(), &filer_pb.PosixLockRequest{Key: key, Op: filer_pb.PosixLockOp_TRY_LOCK, Lock: lk, Locks: held})
		if err != nil {
			t.Fatalf("TRY_LOCK: %v", err)
		}
		return resp
	}

	t.Run("holdings sent with the request", func(t *testing.T) {
		fs := newPosixTestServer(t)
		fs.posixLockReadyAt.Store(time.Now().UnixNano()) // warming up, table empty
		exclusive := pbLock(0, 99, posixlock.Write, 1, 1, 7, false)
		if r := try(fs, pbLock(0, 99, posixlock.Read, 1, 1, 7, false), exclusive); !r.Granted {
			t.Fatalf("downgrade of the owner's own write lock deferred: %+v", r)
		}
		if r := try(fs, pbLock(10, 20, posixlock.Write, 1, 1, 7, false), exclusive); !r.Granted {
			t.Fatalf("narrowing of the owner's own write lock deferred: %+v", r)
		}
		// Upgrades, widenings and other owners' holdings still wait.
		if r := try(fs, pbLock(200, 299, posixlock.Write, 1, 1, 7, false), pbLock(200, 299, posixlock.Read, 1, 1, 7, false)); r.Granted {
			t.Fatal("read-to-write upgrade granted during warm-up")
		}
		if r := try(fs, pbLock(300, 400, posixlock.Read, 1, 1, 7, false), pbLock(300, 399, posixlock.Write, 1, 1, 7, false)); r.Granted {
			t.Fatal("widening granted during warm-up")
		}
		if r := try(fs, pbLock(500, 599, posixlock.Read, 1, 1, 7, false), pbLock(500, 599, posixlock.Write, 1, 2, 7, false)); r.Granted {
			t.Fatal("another owner's holdings granted a request during warm-up")
		}
		if r := try(fs, pbLock(600, 699, posixlock.Read, 1, 1, 7, false), pbLock(600, 699, posixlock.Write, 2, 1, 7, false)); r.Granted {
			t.Fatal("another session's holdings granted a request during warm-up")
		}
	})

	t.Run("holdings in the owner's table", func(t *testing.T) {
		fs := newPosixTestServer(t)
		if r := try(fs, pbLock(0, 99, posixlock.Write, 1, 1, 7, false)); !r.Granted {
			t.Fatal("first lock should be granted")
		}
		fs.posixLockReadyAt.Store(time.Now().UnixNano())
		if r := try(fs, pbLock(0, 99, posixlock.Read, 1, 1, 7, false)); !r.Granted {
			t.Fatalf("downgrade of a lock in the table deferred: %+v", r)
		}
	})

	t.Run("a known conflict still wins", func(t *testing.T) {
		fs := newPosixTestServer(t)
		if _, granted, err := fs.posixLocks.TryLock(key, posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 9, Owner: 1, Pid: 5}, posixlock.Lease{}); err != nil || !granted {
			t.Fatalf("seed lock: granted=%v err=%v", granted, err)
		}
		fs.posixLockReadyAt.Store(time.Now().UnixNano())
		if r := try(fs, pbLock(0, 99, posixlock.Read, 1, 1, 7, false), pbLock(0, 99, posixlock.Write, 1, 1, 7, false)); r.Granted || !r.HasConflict {
			t.Fatalf("a falsely claimed lock overrode a known conflict: %+v", r)
		}
	})
}

// An unlock is never deferred, during warm-up or otherwise.
func TestPosixLockWarmupNeverDefersUnlock(t *testing.T) {
	fs := newPosixTestServer(t)
	if r := posixOp(t, fs, filer_pb.PosixLockOp_TRY_LOCK, pbLock(0, 99, posixlock.Write, 1, 1, 7, false)); !r.Granted {
		t.Fatal("first lock should be granted")
	}
	fs.posixLockReadyAt.Store(time.Now().UnixNano())
	posixOp(t, fs, filer_pb.PosixLockOp_UNLOCK, pbLock(0, 99, posixlock.Unlock, 1, 1, 7, false))
	if _, held := fs.posixLocks.GetLk("s3.fuse.lock:/x", posixlock.Range{Start: 0, End: 99, Type: posixlock.Write, Sid: 2, Owner: 1}); held {
		t.Fatal("unlock during warm-up left the lock held")
	}
}

// The failure seen in qual-repro-sqlite: the filer owning a database's lock is
// killed, the ring drops it, and its successor cannot reach it to confirm the
// key is free. Within the cooling window it defers what it cannot confirm, but
// SQLite's downgrade of its own EXCLUSIVE lock after a commit must still be
// granted, or the commit fails with SQLITE_IOERR_RDLOCK.
func TestPosixLockCoolingAfterOwnerDeathGrantsOwnDowngrade(t *testing.T) {
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadPort := gone.Addr().(*net.TCPAddr).Port
	if err := gone.Close(); err != nil { // the killed owner: connections are refused
		t.Fatalf("close: %v", err)
	}
	dead := pb.NewServerAddressWithGrpcPort(fmt.Sprintf("127.0.0.1:%d", deadPort), deadPort)
	self := pb.ServerAddress("127.0.0.1:1")

	fs := newPosixTestServer(t)
	withRing(fs, self, self, dead)
	fs.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	var key string
	for i := 0; i < 1000 && key == ""; i++ {
		if k := fmt.Sprintf("s3.fuse.lock:/db-%d", i); fs.filer.Dlm.LockRing.GetPrimary(k) == dead {
			key = k
		}
	}
	if key == "" {
		t.Fatal("no key owned by the filer about to die")
	}
	fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{self}, 2) // the ring drops the dead owner
	if got := fs.filer.Dlm.LockRing.PriorOwner(key); got != dead {
		t.Fatalf("PriorOwner(%s) = %q, want the dead owner %q", key, got, dead)
	}

	try := func(lk *filer_pb.PosixLockRange, held ...*filer_pb.PosixLockRange) *filer_pb.PosixLockResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := fs.PosixLock(ctx, &filer_pb.PosixLockRequest{Key: key, Op: filer_pb.PosixLockOp_TRY_LOCK, Lock: lk, Locks: held})
		if err != nil {
			t.Fatalf("TRY_LOCK: %v", err)
		}
		return resp
	}
	exclusive := pbLock(2, 511, posixlock.Write, 1, 1, 7, false)
	// A new lock the successor cannot confirm is deferred, as before.
	if r := try(pbLock(600, 600, posixlock.Write, 1, 1, 7, false)); r.Granted || r.HasConflict {
		t.Fatalf("an unconfirmable new lock should be deferred during cooling: %+v", r)
	}
	// The writer's own downgrade is granted at once.
	if r := try(pbLock(2, 511, posixlock.Read, 1, 1, 7, false), exclusive); !r.Granted {
		t.Fatalf("downgrade of the owner's own EXCLUSIVE lock deferred during cooling: %+v", r)
	}
	// Unlock is never deferred.
	posixOp := func(op filer_pb.PosixLockOp, lk *filer_pb.PosixLockRange) {
		t.Helper()
		if _, err := fs.PosixLock(context.Background(), &filer_pb.PosixLockRequest{Key: key, Op: op, Lock: lk}); err != nil {
			t.Fatalf("%v: %v", op, err)
		}
	}
	posixOp(filer_pb.PosixLockOp_UNLOCK, pbLock(2, 511, posixlock.Unlock, 1, 1, 7, false))
	if _, held := fs.posixLocks.GetLk(key, posixlock.Range{Start: 2, End: 511, Type: posixlock.Write, Sid: 2, Owner: 1}); held {
		t.Fatal("unlock during cooling left the lock held")
	}
}
