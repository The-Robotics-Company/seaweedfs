package mount

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// openLateEventHandle opens path on a handle whose position was stamped at
// 5000 by filer 11, over stored, which the fake filer holds.
func openLateEventHandle(t *testing.T, path util.FullPath, stored *filer_pb.Entry) (*WFS, *contentFlushConditionFiler, *FileHandle, uint64) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	fake := &contentFlushConditionFiler{entry: proto.Clone(stored).(*filer_pb.Entry)}
	startFakeFiler(t, wfs, fake)
	inode := wfs.inodeToPath.Lookup(path, time.Now().Unix(), false, false, 0, true)
	base := proto.Clone(stored).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(base)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, base, 5000, 11)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath(path)
	return wfs, fake, fh, inode
}

// lateEvent is an event filer 22 logged at 3000, before the handle's
// position on filer 11's clock, delivered only now: a restarted filer's log
// replayed to its peers.
func lateEvent(wfs *WFS, t *testing.T, entry *filer_pb.Entry) {
	t.Helper()
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      3000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: entry.Name},
			NewEntry:      entry,
			NewParentPath: "/dir",
			Signatures:    []int32{7, 22},
		},
	}
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply late event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// A late event about the file the name held before (SQLite deletes its WAL
// on close and creates it anew) must not detach the open handle of the file
// the name holds now: detached, the handle takes it for unlinked and every
// later fsync of it succeeds without publishing its writes.
func TestLateEventOfEarlierFileKeepsHandlePublishing(t *testing.T) {
	path := util.FullPath("/dir/t.db-wal")
	stored := flushConditionEntry(1, 2)
	stored.Name = "t.db-wal"
	wfs, fake, fh, inode := openLateEventHandle(t, path, stored)

	earlier := flushConditionEntry(9)
	earlier.Name = "t.db-wal"
	earlier.Attributes.Inode = 7
	lateEvent(wfs, t, earlier)

	if fh.isDeleted {
		t.Fatal("handle detached as replaced by a late event about the file the name held before")
	}
	if got, found := wfs.inodeToPath.GetInode(path); !found || got != inode {
		t.Fatalf("name answers to inode %d (found %v), want the open file's %d", got, found, inode)
	}

	// A commit: a frame written, then fsync.
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 3, Cookie: 1}, Offset: 2, Size: 1, ModifiedTsNs: 3})
	})
	fh.dirtyMetadata = true
	if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("fsync: %v", code)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.calls != 1 {
		t.Fatalf("fsync acknowledged after %d publications, want 1", fake.calls)
	}
	if got := chunkFileKeys(fake.entry); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("stored chunks %v, want [1 2 3]", got)
	}
}

// A late event about an earlier version of the same file must not roll the
// handle back: with the old entry as its base, every flush is refused.
func TestLateEventOfEarlierVersionKeepsHandleBase(t *testing.T) {
	path := util.FullPath("/dir/t.db")
	stored := flushConditionEntry(1, 2)
	stored.Name = "t.db"
	wfs, fake, fh, _ := openLateEventHandle(t, path, stored)
	before := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)

	earlier := flushConditionEntry(1)
	earlier.Name = "t.db"
	lateEvent(wfs, t, earlier)

	if got := fh.baseEntry.Load(); !proto.Equal(got, before) {
		t.Fatalf("handle base rolled back to %v, want %v", got, before)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 3, Cookie: 1}, Offset: 2, Size: 1, ModifiedTsNs: 3})
	})
	fh.dirtyMetadata = true
	if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("flush after the late event: %v", code)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if got := chunkFileKeys(fake.entry); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("stored chunks %v, want [1 2 3]", got)
	}
}

// A peer's change another filer logged under a clock behind the handle's
// still reaches the handle: the filer's entry decides, and it holds the change.
func TestForeignEventBehindHandleClockAppliesStoredEntry(t *testing.T) {
	path := util.FullPath("/dir/file")
	stored := flushConditionEntry(1)
	wfs, fake, fh, _ := openLateEventHandle(t, path, stored)

	changed := flushConditionEntry(1, 2)
	fake.mu.Lock()
	fake.entry = proto.Clone(changed).(*filer_pb.Entry)
	fake.mu.Unlock()
	lateEvent(wfs, t, changed)

	if got := chunkFileKeys(fh.GetEntry().GetEntry()); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("handle chunks %v, want the peer's [1 2]", got)
	}
	if fh.isDeleted {
		t.Fatal("handle detached by a peer's update in place")
	}
}

// When the filer cannot be asked, a late foreign event is not applied: a
// handle that missed a peer's change still publishes conditionally, but one
// rolled back or detached by a stale event loses writes.
func TestLateForeignEventWithoutFilerKeepsHandle(t *testing.T) {
	path := util.FullPath("/dir/t.db-wal")
	stored := flushConditionEntry(1, 2)
	stored.Name = "t.db-wal"
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = time.Second
	inode := wfs.inodeToPath.Lookup(path, time.Now().Unix(), false, false, 0, true)
	base := proto.Clone(stored).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(base)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, base, 5000, 11)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath(path)

	earlier := flushConditionEntry(9)
	earlier.Name = "t.db-wal"
	earlier.Attributes.Inode = 7
	lateEvent(wfs, t, earlier)

	if fh.isDeleted {
		t.Fatal("handle detached by a late event the filer could not confirm")
	}
	if got := chunkFileKeys(fh.GetEntry().GetEntry()); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("handle chunks %v, want its own [1 2]", got)
	}
}
