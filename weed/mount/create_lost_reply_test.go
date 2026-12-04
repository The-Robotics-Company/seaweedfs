package mount

import (
	"context"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lostReplyFiler stores the first create it is sent and fails it as a filer
// killed after its store write does: the client sees a transport error, and a
// retry finds the entry it stored. peer, when set, is stored instead of the
// request: another mount's create that landed while the reply was lost.
type lostReplyFiler struct {
	filer_pb.SeaweedFilerServer
	mu   sync.Mutex
	lost bool
	peer func(r *filer_pb.CreateEntryRequest)
}

func (s *lostReplyFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	lose := !s.lost
	s.lost = true
	s.mu.Unlock()
	if lose && s.peer != nil {
		s.peer(r)
		return nil, status.Error(codes.Unavailable, "filer killed")
	}
	resp, err := s.SeaweedFilerServer.CreateEntry(ctx, r)
	if lose && err == nil && resp.GetErrorCode() == filer_pb.FilerError_OK && resp.GetError() == "" {
		return nil, status.Error(codes.Unavailable, "filer killed")
	}
	return resp, err
}

// An O_EXCL create whose first attempt stored the file but lost the reply
// opens the file it created, instead of failing with EEXIST and leaving it
// empty; a peer's file at the name still fails it.
func TestExclusiveCreateLostReply(t *testing.T) {
	for _, name := range []string{"own", "peer"} {
		t.Run(name, func(t *testing.T) {
			fake := newExclusiveCreateFiler()
			filer := &lostReplyFiler{SeaweedFilerServer: fake}
			if name == "peer" {
				filer.peer = func(r *filer_pb.CreateEntryRequest) {
					storePeerFile(t, fake, r.Entry.Name, 0)
				}
			}
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, filer)
			out := &fuse.CreateOut{}
			st := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "f", out)
			if name == "peer" {
				if st != fuse.Status(syscall.EEXIST) {
					t.Fatalf("Create over a peer's file = %v, want EEXIST", st)
				}
				return
			}
			if st != fuse.OK {
				t.Fatalf("Create = %v, want OK: the file it stored is its own", st)
			}
			fh := wfs.GetHandle(FileHandleId(out.Fh))
			if fh == nil || fh.dirtyMetadata || fh.baseEntry.Load() == nil {
				t.Fatal("the create should leave a clean handle over the stored entry")
			}
			stored := fake.stored("/f")
			if stored == nil || stored.Attributes.Inode != out.Ino {
				t.Fatalf("stored %v, opened inode %d", stored, out.Ino)
			}
		})
	}
}

// A content flush whose first attempt stored the entry but lost the reply is
// acknowledged, not failed with EIO by the retry the stored entry refuses: a
// deferred create (IF_NOT_EXISTS) and a flush over a stored base
// (IF_ENTRY_EQUAL). The next flush publishes over what was stored.
func TestContentFlushLostReply(t *testing.T) {
	for _, name := range []string{"deferred-create", "stored-base", "peer"} {
		t.Run(name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			var observed, current *filer_pb.Entry
			if name == "stored-base" {
				observed, current = flushConditionEntry(1), flushConditionEntry(1)
				wfs.mapPbIdFromFilerToLocal(observed)
			}
			live := flushConditionEntry(1, 3)
			live.Chunks[1].Offset = 2
			wfs.mapPbIdFromFilerToLocal(live)
			fake := &contentFlushConditionFiler{entry: current}
			filer := &lostReplyFiler{SeaweedFilerServer: fake}
			if name == "peer" {
				filer.peer = func(*filer_pb.CreateEntryRequest) {
					fake.mu.Lock()
					defer fake.mu.Unlock()
					fake.entry = flushConditionEntry(4)
					fake.entry.Attributes.Inode = 99
				}
			}
			startFakeFiler(t, wfs, filer)
			fh := newFileHandle(wfs, 1, 42, live)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			fh.baseEntry.Store(observed)
			fh.dirtyMetadata = true
			fh.RememberPath(util.FullPath("/dir/file"))
			code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0)
			if name == "peer" {
				if code == fuse.OK {
					t.Fatal("flush acknowledged over a peer's file")
				}
				return
			}
			if code != fuse.OK {
				t.Fatalf("flush = %v, want OK: the entry stored is the one it sent", code)
			}
			if fh.dirtyMetadata {
				t.Fatal("acknowledged flush remains dirty")
			}
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 5, Cookie: 1}, Offset: 3, Size: 1, ModifiedTsNs: 5})
				e.Attributes.FileSize = 4
			})
			fh.dirtyMetadata = true
			if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
				t.Fatalf("next flush = %v", code)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if got := chunkFileKeys(fake.entry); !slices.Equal(got, []uint64{1, 3, 5}) {
				t.Fatalf("stored chunks %v", got)
			}
			// lost first send, its refused retry, the next flush
			if fake.calls != 3 {
				t.Fatalf("%d creates sent, want 3", fake.calls)
			}
		})
	}
}
