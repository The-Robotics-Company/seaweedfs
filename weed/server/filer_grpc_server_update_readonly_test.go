package weed_server

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newReadOnlyUpdateServer serves a store holding /locked/g.txt of 1 MiB, with
// /locked/ under a read-only rule, as a quota lock sets it.
func newReadOnlyUpdateServer(t *testing.T) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	store.entries["/locked"] = newDirectoryEntry("/locked", 102)
	g := newFileEntry("/locked/g.txt", 103)
	g.FileSize = 1 << 20
	store.entries["/locked/g.txt"] = g
	f := newRenameTestFiler(t, store)
	if err := f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/locked/", ReadOnly: true}); err != nil {
		t.Fatalf("set location conf: %v", err)
	}
	return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, store
}

func updateSize(fs *FilerServer, size uint64, mode uint32) error {
	_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
		Directory: "/locked",
		Entry: &filer_pb.Entry{
			Name:       "g.txt",
			Attributes: &filer_pb.FuseAttributes{FileSize: size, FileMode: mode, Mtime: 1700000005, Inode: 103},
		},
	})
	return err
}

// A truncate up in a read-only path is refused like a create there: otherwise
// it grows a path locked over its quota (qual-quota: a sparse file grown from
// 768 MiB past its limit). The refusal is the read-only verdict, which clients
// tell from a filer failure.
func TestUpdateGrowingFileInReadOnlyPathIsRefused(t *testing.T) {
	fs, store := newReadOnlyUpdateServer(t)
	err := updateSize(fs, 3<<20, 0644)
	if !errors.Is(err, filer_pb.ErrReadOnly) {
		t.Fatalf("grow /locked/g.txt: %v, want ErrReadOnly", err)
	}
	if filer_pb.LegacyReadOnlyError(err.Error()) == nil {
		t.Fatalf("grow /locked/g.txt: %q does not read as a read-only verdict once it crosses gRPC", err)
	}
	if got := store.entries["/locked/g.txt"].FileSize; got != 1<<20 {
		t.Fatalf("refused update applied: size %d", got)
	}
}

// Updates that keep or shrink the size stay allowed under the lock: they free
// space or change no data.
func TestUpdateKeepingOrShrinkingInReadOnlyPathIsAllowed(t *testing.T) {
	fs, store := newReadOnlyUpdateServer(t)
	if err := updateSize(fs, 1<<20, 0600); err != nil {
		t.Fatalf("chmod /locked/g.txt: %v", err)
	}
	if err := updateSize(fs, 1<<10, 0600); err != nil {
		t.Fatalf("truncate down /locked/g.txt: %v", err)
	}
	if got := store.entries["/locked/g.txt"].FileSize; got != 1<<10 {
		t.Fatalf("size %d after truncate down, want %d", got, 1<<10)
	}
}
