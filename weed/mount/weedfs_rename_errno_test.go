package mount

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A rename whose source the store no longer has fails with "no entry is
// found", which the client must see as ENOENT, not EIO.
func TestRenameErrorStatus(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want fuse.Status
	}{
		{fmt.Errorf("rename /a/b: %w", filer_pb.ErrNotFound), fuse.Status(syscall.ENOENT)},
		{errors.New("rpc error: code = Unknown desc = " + filer_pb.ErrNotFound.Error()), fuse.Status(syscall.ENOENT)},
		{errors.New("/a/b not found"), fuse.Status(syscall.ENOENT)},
		{errors.New("directory /a/b not empty"), fuse.Status(syscall.ENOTEMPTY)},
		{errors.New("/a not directory"), fuse.ENOTDIR},
		{errors.New("connection refused"), fuse.EIO},
	} {
		if got := renameErrorStatus(tc.err); got != tc.want {
			t.Errorf("renameErrorStatus(%q) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
