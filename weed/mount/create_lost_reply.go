package mount

import (
	"bytes"
	"context"
	"errors"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A create the filer stored can still fail at the client: a filer killed after
// its store write, or one forwarding to the path's owner, never answers, and
// the client retries on the next filer. An exclusive or conditional create is
// then refused by the entry its own first attempt stored, and the client
// reported EEXIST or EIO for a file that is there, written as asked.

// storedAsSent reports whether stored is the entry sent, as the filer keeps
// it: its name, kind, link, content, chunks, and the attributes a create
// chooses. The filer adds its commit stamp and an atime, and drops crtime's
// nanoseconds. A create's inode is derived from its path and second, but its
// mtime carries nanoseconds and its chunks their file ids, so another mount's
// create of the same name is not taken for it.
func storedAsSent(stored, sent *filer_pb.Entry) bool {
	if stored == nil || sent == nil || stored.Name != sent.Name || stored.IsDirectory != sent.IsDirectory ||
		!bytes.Equal(stored.HardLinkId, sent.HardLinkId) || !bytes.Equal(stored.Content, sent.Content) ||
		len(stored.Chunks) != len(sent.Chunks) {
		return false
	}
	a, b := stored.GetAttributes(), sent.GetAttributes()
	if a == nil || b == nil || a.Inode != b.Inode || a.Crtime != b.Crtime || a.Mtime != b.Mtime || a.MtimeNs != b.MtimeNs ||
		a.FileMode != b.FileMode || a.Uid != b.Uid || a.Gid != b.Gid || a.FileSize != b.FileSize ||
		a.SymlinkTarget != b.SymlinkTarget || a.Rdev != b.Rdev {
		return false
	}
	keys := make(map[string]int, len(sent.Chunks))
	for _, c := range sent.Chunks {
		keys[contentChunkKey(c)]++
	}
	for _, c := range stored.Chunks {
		key := contentChunkKey(c)
		if keys[key] == 0 {
			return false
		}
		keys[key]--
	}
	return true
}

// storedEntryResponse is the answer a create whose reply was lost would have
// had: the event of the entry stored, at its commit stamp.
func storedEntryResponse(dir string, stored *filer_pb.Entry, created bool) *filer_pb.CreateEntryResponse {
	event := metadataUpdateEvent(dir, stored)
	if created {
		event = metadataCreateEvent(dir, stored)
	}
	event.TsNs = stored.CommitTsNs
	return &filer_pb.CreateEntryResponse{LogTsNs: stored.CommitTsNs, MetadataEvent: event}
}

// createExclusiveEntry sends an exclusive create as streamCreateEntry does. When the
// filer refuses it for an existing entry after an attempt that got no answer,
// and the entry is the one sent, that attempt stored it: the create succeeded.
func (wfs *WFS) createExclusiveEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, unanswered, err := wfs.streamCreateEntryTracked(ctx, req)
	if !unanswered || !errors.Is(err, filer_pb.ErrEntryAlreadyExists) && !errors.Is(err, filer_pb.ErrPreconditionFailed) {
		return resp, err
	}
	stored := wfs.lookupRefusedEntry(ctx, req.Directory, req.Entry.Name)
	if !storedAsSent(stored, req.Entry) {
		return resp, err
	}
	glog.V(0).Infof("create %s: stored by an attempt whose reply was lost", util.FullPath(req.Directory).Child(req.Entry.Name))
	return storedEntryResponse(req.Directory, stored, true), nil
}
