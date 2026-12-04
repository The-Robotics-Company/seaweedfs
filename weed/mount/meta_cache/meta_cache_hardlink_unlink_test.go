package meta_cache

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func hardLinkName(id, name string, count int32) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, HardLinkId: []byte(id), HardLinkCounter: count,
		Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0o100644, Inode: 42}}
}

func applyEvent(t *testing.T, mc *MetaCache, tsNs int64, oldEntry, newEntry *filer_pb.Entry) {
	t.Helper()
	resp := &filer_pb.SubscribeMetadataResponse{Directory: "/d", TsNs: tsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewEntry: newEntry}}
	if oldEntry != nil && newEntry != nil {
		resp.EventNotification.NewParentPath = "/d"
	}
	if err := mc.ApplyMetadataResponse(context.Background(), resp, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply event at %d: %v", tsNs, err)
	}
}

func wantLinks(t *testing.T, mc *MetaCache, want int32, paths ...util.FullPath) {
	t.Helper()
	for _, p := range paths {
		entry, _, err := mc.FindEntry(context.Background(), p)
		if err != nil {
			t.Fatalf("find %s: %v", p, err)
		}
		if entry.HardLinkCounter != want {
			t.Errorf("%s has %d links, want %d", p, entry.HardLinkCounter, want)
		}
	}
}

// A peer's unlink of one name of a hard-linked file arrives as a delete event
// of that name alone. The file's other cached names kept the count from
// before it: storm.sh saw "3 links, want 2" on every mount but the one that
// unlinked, for good.
func TestPeerUnlinkLowersTheCountOfTheOtherNames(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	for i, name := range []string{"a", "b", "c"} {
		applyEvent(t, mc, int64(100+i), nil, hardLinkName("file-1", name, 3))
	}

	applyEvent(t, mc, 200, hardLinkName("file-1", "a", 3), nil)
	wantLinks(t, mc, 2, "/d/b", "/d/c")

	// delivered again: the name is gone, nothing is taken off twice
	applyEvent(t, mc, 200, hardLinkName("file-1", "a", 3), nil)
	wantLinks(t, mc, 2, "/d/b", "/d/c")

	applyEvent(t, mc, 300, hardLinkName("file-1", "b", 2), nil)
	wantLinks(t, mc, 1, "/d/c")
}

// A rename over a hard-linked name reaches peers as a delete of the name
// replaced, then the rename onto it.
func TestPeerRenameOverLowersTheCountOfTheReplacedFile(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	applyEvent(t, mc, 100, nil, hardLinkName("file-1", "a", 2))
	applyEvent(t, mc, 101, nil, hardLinkName("file-1", "b", 2))
	applyEvent(t, mc, 102, nil, hardLinkName("file-2", "x", 1))

	applyEvent(t, mc, 200, hardLinkName("file-1", "b", 2), nil)
	applyEvent(t, mc, 201, &filer_pb.Entry{Name: "x"}, hardLinkName("file-2", "b", 1))
	wantLinks(t, mc, 1, "/d/a", "/d/b")
}

// A count newer than the unlink already left its name out: a delete event
// that arrives after a later write of the file takes nothing off.
func TestDelayedPeerUnlinkKeepsANewerCount(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	applyEvent(t, mc, 100, nil, hardLinkName("file-1", "a", 3))
	applyEvent(t, mc, 101, nil, hardLinkName("file-1", "b", 3))
	applyEvent(t, mc, 102, nil, hardLinkName("file-1", "c", 3))

	// the filer unlinked c at 200, then linked d at 300 (3 - 1 + 1)
	applyEvent(t, mc, 300, nil, hardLinkName("file-1", "d", 3))
	applyEvent(t, mc, 200, hardLinkName("file-1", "c", 3), nil)
	wantLinks(t, mc, 3, "/d/a", "/d/b", "/d/d")
}

// A name that holds another file by the time the delete of the hard-linked one
// arrives was already taken off, by the write that replaced it.
func TestUnlinkOfAReplacedNameKeepsTheCount(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	applyEvent(t, mc, 100, nil, hardLinkName("file-1", "a", 3))
	applyEvent(t, mc, 101, nil, hardLinkName("file-1", "b", 3))
	applyEvent(t, mc, 102, nil, hardLinkName("file-1", "c", 3))
	applyEvent(t, mc, 103, nil, hardLinkName("file-2", "x", 1))

	// this mount's own rename of x over c, applied from its response
	applyEvent(t, mc, 200, &filer_pb.Entry{Name: "x"}, hardLinkName("file-2", "c", 1))
	wantLinks(t, mc, 2, "/d/a", "/d/b")
	// then the delete of c the filer logged for it
	applyEvent(t, mc, 201, hardLinkName("file-1", "c", 3), nil)
	wantLinks(t, mc, 2, "/d/a", "/d/b")
}

// buildListing builds /d from a listing of names at snapshotTsNs, as
// EnsureVisited does.
func buildListing(t *testing.T, mc *MetaCache, snapshotTsNs int64, names ...*filer_pb.Entry) {
	t.Helper()
	ctx := context.Background()
	var entries, linked []*filer.Entry
	for _, name := range names {
		entry := filer.FromPbEntry("/d", name)
		entries = append(entries, entry)
		if len(entry.HardLinkId) > 0 {
			linked = append(linked, entry)
		}
	}
	if err := mc.BeginDirectoryBuild(ctx, "/d"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := mc.doBatchInsertEntries(ctx, entries); err != nil {
		t.Fatalf("batch insert: %v", err)
	}
	if err := mc.CompleteDirectoryBuildLinked(ctx, "/d", snapshotTsNs, nil, linked); err != nil {
		t.Fatalf("complete build: %v", err)
	}
}

// A directory listed after its hard links were made stored every name with a
// count of its own and no shared record, so the delete of one name reached
// none of the others.
func TestPeerUnlinkLowersTheCountOfListedNames(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	buildListing(t, mc, 150, hardLinkName("file-1", "a", 3), hardLinkName("file-1", "b", 3), hardLinkName("file-1", "c", 3))

	applyEvent(t, mc, 200, hardLinkName("file-1", "a", 3), nil)
	wantLinks(t, mc, 2, "/d/b", "/d/c")
}

// A listing replaces the record an earlier event left, which every cached name
// reads over the count the listing stored with it; a record newer than the
// listing stays.
func TestListingReplacesAnOlderLinkRecord(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	applyEvent(t, mc, 100, nil, hardLinkName("file-1", "a", 3))
	applyEvent(t, mc, 101, nil, hardLinkName("file-1", "b", 3))
	applyEvent(t, mc, 102, nil, hardLinkName("file-1", "c", 3))
	applyEvent(t, mc, 103, nil, hardLinkName("file-2", "x", 2))
	applyEvent(t, mc, 400, nil, hardLinkName("file-2", "y", 2))

	// relisted at 300: c went at some point this mount did not hear of
	buildListing(t, mc, 300, hardLinkName("file-1", "a", 2), hardLinkName("file-1", "b", 2), hardLinkName("file-2", "x", 1), hardLinkName("file-2", "y", 1))
	wantLinks(t, mc, 2, "/d/a", "/d/b")
	wantLinks(t, mc, 2, "/d/x", "/d/y")
}

// A name in a directory this mount never listed is not cached, and its delete
// lowers the count all the same: the file's names in listed directories read
// it.
func TestUnlinkInAnUncachedDirectoryLowersTheCount(t *testing.T) {
	cached := map[util.FullPath]bool{"/": true, "/d": true}
	mc, _, _, _ := newTestMetaCache(t, cached)
	defer mc.Shutdown()
	applyEvent(t, mc, 100, nil, hardLinkName("file-1", "a", 3))
	applyEvent(t, mc, 101, nil, hardLinkName("file-1", "b", 3))

	unlink := func(dir string, tsNs int64, name *filer_pb.Entry) {
		t.Helper()
		if err := mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{Directory: dir, TsNs: tsNs,
			EventNotification: &filer_pb.EventNotification{OldEntry: name}}, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply delete at %d: %v", tsNs, err)
		}
	}
	unlink("/e", 200, hardLinkName("file-1", "c", 3))
	wantLinks(t, mc, 2, "/d/a", "/d/b")
}

// A listed directory can miss a name its file still counts: the listing ran
// before the name was made and the create never reached this mount. Its
// delete lowers the count all the same. A name this mount removed itself left
// a tombstone that keeps a late delete from taking it off twice.
func TestUnlinkOfANameMissingFromACachedDirectory(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	buildListing(t, mc, 100, hardLinkName("file-1", "a", 4), hardLinkName("file-1", "b", 4))

	applyEvent(t, mc, 200, hardLinkName("file-1", "c", 4), nil)
	wantLinks(t, mc, 3, "/d/a", "/d/b")

	// this mount's rename of x over d, then of x on to e, applied from their
	// answers before the filer's log brings the delete of d
	applyEvent(t, mc, 300, nil, hardLinkName("file-1", "d", 3))
	applyEvent(t, mc, 301, nil, hardLinkName("file-2", "x", 1))
	applyEvent(t, mc, 400, &filer_pb.Entry{Name: "x"}, hardLinkName("file-2", "d", 1))
	wantLinks(t, mc, 2, "/d/a", "/d/b")
	applyEvent(t, mc, 500, &filer_pb.Entry{Name: "d"}, hardLinkName("file-2", "e", 1))
	applyEvent(t, mc, 401, hardLinkName("file-1", "d", 3), nil)
	wantLinks(t, mc, 2, "/d/a", "/d/b")
}

// Every name of a hard-linked file reads the file's shared record, and with
// it the commit stamp of the file's last write through any name. The delete
// of one name, logged on another filer and delivered after a later link of
// the file, was fenced out by that stamp: the name stayed in the cache for
// good (storm.sh on rc2: "d2/client-aws-1.9463: unexpected").
func TestDelayedUnlinkRemovesANameWhoseFileWasWrittenSince(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/d": true})
	defer mc.Shutdown()
	stamped := func(name string, count int32, tsNs int64) *filer_pb.Entry {
		entry := hardLinkName("file-1", name, count)
		entry.CommitTsNs = tsNs
		return entry
	}
	applyEvent(t, mc, 100, nil, stamped("a", 2, 100))
	applyEvent(t, mc, 101, nil, stamped("b", 2, 101))

	// the filer unlinked a at 200, then linked c at 300 (2 - 1 + 1)
	applyEvent(t, mc, 300, stamped("b", 1, 101), stamped("b", 2, 300))
	applyEvent(t, mc, 300, nil, stamped("c", 2, 300))
	applyEvent(t, mc, 200, stamped("a", 2, 100), nil)

	if entry, _, err := mc.FindEntry(context.Background(), "/d/a"); err == nil && entry != nil {
		t.Errorf("/d/a is still cached after its delete")
	}
	wantLinks(t, mc, 2, "/d/b", "/d/c")
}
