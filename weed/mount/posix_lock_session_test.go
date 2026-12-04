package mount

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// posixLockFiler serves PosixLock from a lock manager, as an owner filer does.
type posixLockFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	locks *posixlock.Manager
}

func (f *posixLockFiler) PosixLock(_ context.Context, req *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	l := req.GetLock()
	lk := posixlock.Range{Start: l.GetStart(), End: l.GetEnd(), Type: l.GetType(), Sid: l.GetSid(), Owner: l.GetOwner(), Pid: l.GetPid(), IsFlock: l.GetIsFlock()}
	resp := &filer_pb.PosixLockResponse{}
	switch req.Op {
	case filer_pb.PosixLockOp_GET_LK:
		if c, found := f.locks.GetLk(req.Key, lk); found {
			resp.HasConflict = true
			resp.Conflict = &filer_pb.PosixLockRange{Start: c.Start, End: c.End, Type: c.Type, Sid: c.Sid, Owner: c.Owner, Pid: c.Pid}
		}
	case filer_pb.PosixLockOp_TRY_LOCK:
		_, granted, err := f.locks.TryLock(req.Key, lk, posixlock.Lease{})
		if err != nil {
			return nil, err
		}
		resp.Granted = granted
	case filer_pb.PosixLockOp_UNLOCK:
		f.locks.Unlock(req.Key, lk)
	}
	return resp, nil
}

// restartedMount is a mount process started on a mount point whose previous
// process, lock session prev, was killed: its cache directory still names prev.
func restartedMount(t *testing.T, fake *posixLockFiler, prev uint64) *WFS {
	t.Helper()
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	wfs.posixSid = prev + 1
	wfs.posixHint = newPosixLockHint()
	wfs.posixOwn = posixlock.NewManager()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, posixSessionFile), []byte(strconv.FormatUint(prev, 16)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	wfs.startPosixSession(dir)
	return wfs
}

// SQLite's check whether it is the first connection to a WAL database: F_GETLK
// for a write lock on the -shm file's DMS byte, which every open connection
// holds a read lock on.
func dmsProbe(typ uint32) *fuse.LkIn {
	return &fuse.LkIn{
		InHeader: fuse.InHeader{NodeId: 1},
		Owner:    7,
		Lk:       fuse.FileLock{Start: 128, End: 128, Typ: typ, Pid: 42},
	}
}

// A mount process restarted after a crash must not report the locks of the
// processes that used the dead one: it waits until the filer reaped them.
// SQLite took the dead writer's lock on the DMS byte for a live connection,
// skipped the WAL recovery, read the WAL index the dead mount left in the -shm
// file, and lost the transactions committed after that index was written.
func TestRestartedMountWaitsForDeadSessionLocks(t *testing.T) {
	defer func(w time.Duration) { posixPredecessorWait = w }(posixPredecessorWait)
	posixPredecessorWait = 2 * time.Second

	const dead = uint64(0xdead)
	locks := posixlock.NewManager()
	key := posixLockKeyPrefix + "/"
	if _, granted, err := locks.TryLock(key, posixlock.Range{Start: 128, End: 128, Type: posixlock.Read, Sid: dead, Owner: 3, Pid: 9}, posixlock.Lease{}); err != nil || !granted {
		t.Fatalf("dead session's lock: granted %v, %v", granted, err)
	}
	// The dead mount renewed its lease until it was killed.
	locks.Reassert(key, posixlock.Session{Sid: dead}, []posixlock.Range{{Start: 128, End: 128, Type: posixlock.Read, Owner: 3, Pid: 9}}, posixlock.Lease{})
	// The filer reaps the session a while after the restart, as its sweeper
	// does once the lease lapsed.
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		time.Sleep(500 * time.Millisecond)
		locks.ReapExpired(100 * time.Millisecond)
	}()
	t.Cleanup(func() { <-reaped })

	wfs := restartedMount(t, &posixLockFiler{locks: locks}, dead)

	var out fuse.LkOut
	if st := wfs.GetLk(nil, dmsProbe(f_WRLCK), &out); st != fuse.OK {
		t.Fatalf("GetLk: %v", st)
	}
	if out.Lk.Typ != f_UNLCK {
		t.Fatalf("GetLk on the restarted mount reports the dead session's lock (type %d, pid %d): an application takes it for a live holder", out.Lk.Typ, out.Lk.Pid)
	}
	if st := wfs.SetLk(nil, dmsProbe(f_WRLCK)); st != fuse.OK {
		t.Fatalf("SetLk after the dead session's locks were reaped: %v", st)
	}
}

// Without a predecessor, or after a handover that kept the session, lock calls
// do not wait.
func TestPosixSessionWaitsOnlyAfterAnotherSession(t *testing.T) {
	defer func(w time.Duration) { posixPredecessorWait = w }(posixPredecessorWait)
	posixPredecessorWait = time.Hour

	for name, prev := range map[string]string{"fresh": "", "same session": "2a"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, posixSessionFile)
			if prev != "" {
				if err := os.WriteFile(file, []byte(prev+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			wfs := &WFS{posixSid: 0x2a}
			wfs.startPosixSession(dir)
			if st := wfs.waitPosixPredecessor(nil); st != fuse.OK {
				t.Fatalf("wait: %v", st)
			}
			if got, err := os.ReadFile(file); err != nil || string(got) != "2a\n" {
				t.Fatalf("session file %q, %v", got, err)
			}
		})
	}

	wfs := &WFS{posixSid: 0x2a}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, posixSessionFile), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	wfs.startPosixSession(dir)
	cancel := make(chan struct{})
	close(cancel)
	if st := wfs.waitPosixPredecessor(cancel); st != fuse.EINTR {
		t.Fatalf("interrupted wait after a dead predecessor: %v, want EINTR", st)
	}
}
