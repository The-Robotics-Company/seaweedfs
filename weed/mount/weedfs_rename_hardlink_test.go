package mount

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// linkCountingFiler takes the name a rename replaces off its hard-linked
// file's other names, as the filer's store does.
type linkCountingFiler struct {
	*renameRaceFiler
}

func (s linkCountingFiler) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	s.mu.Lock()
	if replaced := s.entries[util.NewFullPath(r.NewDirectory, r.NewName)]; replaced != nil && len(replaced.HardLinkId) > 0 {
		for _, entry := range s.entries {
			if bytes.Equal(entry.HardLinkId, replaced.HardLinkId) {
				entry.HardLinkCounter--
			}
		}
	}
	s.mu.Unlock()
	return s.renameRaceFiler.StreamRenameEntry(r, stream)
}

// A rename over one name of a hard-linked file leaves its other names one link
// fewer. The rename's answer carries the moved entry alone, and where the
// replaced name was not cached nothing took it off the count the file's cached
// names read: storm.sh saw "2 links, want 1" right after its own rename.
func TestRenameOverAHardLinkLowersTheCountOfItsOtherNames(t *testing.T) {
	wfs, _ := newCreateTestWFS(t)
	fake := linkCountingFiler{&renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, fake)
	attrs := func() *filer_pb.FuseAttributes {
		return &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: 77}
	}
	dirInodes := map[util.FullPath]uint64{}
	for _, dir := range []util.FullPath{"/cached", "/listed-never"} {
		_, name := dir.DirAndName()
		fake.entries[dir] = &filer_pb.Entry{Name: name, IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0o777 | 1<<31), Uid: 123, Gid: 456, Mtime: 1, Crtime: 1}}
		dirInodes[dir] = wfs.inodeToPath.Lookup(dir, time.Now().Unix(), true, false, 0, true)
	}
	wfs.inodeToPath.MarkChildrenCached("/cached")

	// one name of the file in a cached directory, the other in one never listed
	sibling := &filer_pb.Entry{Name: "kept", HardLinkId: []byte("file-1"), HardLinkCounter: 2, Attributes: attrs()}
	fake.entries["/cached/kept"] = sibling
	fake.entries["/listed-never/replaced"] = &filer_pb.Entry{Name: "replaced", HardLinkId: []byte("file-1"), HardLinkCounter: 2, Attributes: attrs()}
	fake.entries["/listed-never/source"] = &filer_pb.Entry{Name: "source", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 123, Gid: 456, Mtime: 1, Crtime: 1, Inode: 88}}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/cached", sibling), 0); err != nil {
		t.Fatalf("cache %s: %v", "/cached/kept", err)
	}
	wfs.inodeToPath.Lookup("/cached/kept", 1, false, true, 77, true)
	wfs.inodeToPath.Lookup("/listed-never/replaced", 1, false, true, 77, true)

	if code := renameFile(wfs, dirInodes["/listed-never"], dirInodes["/listed-never"], "source", "replaced"); code != fuse.OK {
		t.Fatalf("rename: %v", code)
	}
	kept, _, err := wfs.metaCache.FindEntry(context.Background(), "/cached/kept")
	if err != nil || kept == nil {
		t.Fatalf("find /cached/kept: %v", err)
	}
	if kept.HardLinkCounter != 1 {
		t.Errorf("/cached/kept has %d links, want 1", kept.HardLinkCounter)
	}
}
