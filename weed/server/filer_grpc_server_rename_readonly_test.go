package weed_server

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newReadOnlyRenameServer serves a store holding /free/f.txt and /locked/g.txt,
// with /locked/ under a read-only rule, as a quota lock sets it.
func newReadOnlyRenameServer(t *testing.T) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	store.entries["/free"] = newDirectoryEntry("/free", 100)
	store.entries["/free/f.txt"] = newFileEntry("/free/f.txt", 101)
	store.entries["/locked"] = newDirectoryEntry("/locked", 102)
	store.entries["/locked/g.txt"] = newFileEntry("/locked/g.txt", 103)
	f := newRenameTestFiler(t, store)
	if err := f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/locked/", ReadOnly: true}); err != nil {
		t.Fatalf("set location conf: %v", err)
	}
	return &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}, store
}

type renameCall func(fs *FilerServer, oldDir, oldName, newDir, newName string) error

var renameCalls = map[string]renameCall{
	"AtomicRenameEntry": func(fs *FilerServer, oldDir, oldName, newDir, newName string) error {
		_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName})
		return err
	},
	"StreamRenameEntry": func(fs *FilerServer, oldDir, oldName, newDir, newName string) error {
		return fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName}, &renameTestStream{})
	},
}

func wantEntry(t *testing.T, store *renameTestStore, path string, present bool) {
	t.Helper()
	_, err := store.FindEntry(context.Background(), util.FullPath(path))
	if present && err != nil {
		t.Fatalf("%s: %v, want it present", path, err)
	}
	if !present && err != filer_pb.ErrNotFound {
		t.Fatalf("%s: %v, want it absent", path, err)
	}
}

// A rename into a read-only path is refused like a create there: otherwise it
// moves data into a path locked over its quota. The refusal is the read-only
// verdict, which clients tell from a filer failure.
func TestRenameIntoReadOnlyPathIsRefused(t *testing.T) {
	for name, rename := range renameCalls {
		t.Run(name, func(t *testing.T) {
			fs, store := newReadOnlyRenameServer(t)
			err := rename(fs, "/free", "f.txt", "/locked", "f.txt")
			if !errors.Is(err, filer_pb.ErrReadOnly) {
				t.Fatalf("rename into /locked: %v, want ErrReadOnly", err)
			}
			if filer_pb.LegacyReadOnlyError(err.Error()) == nil {
				t.Fatalf("rename into /locked: %q does not read as a read-only verdict once it crosses gRPC", err)
			}
			wantEntry(t, store, "/free/f.txt", true)
			wantEntry(t, store, "/locked/f.txt", false)
		})
	}
}

// A rename out of a read-only path is allowed, as a delete there is: both free
// space under the lock.
func TestRenameOutOfReadOnlyPathIsAllowed(t *testing.T) {
	for name, rename := range renameCalls {
		t.Run(name, func(t *testing.T) {
			fs, store := newReadOnlyRenameServer(t)
			if err := rename(fs, "/locked", "g.txt", "/free", "g.txt"); err != nil {
				t.Fatalf("rename out of /locked: %v", err)
			}
			wantEntry(t, store, "/locked/g.txt", false)
			wantEntry(t, store, "/free/g.txt", true)
		})
	}
}
