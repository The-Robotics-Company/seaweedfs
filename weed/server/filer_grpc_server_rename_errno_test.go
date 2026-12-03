package weed_server

import (
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A rename whose source the store no longer has fails with "no entry is
// found", which the stream reports as ENOENT, not EIO.
func TestRenameErrnoMissingSource(t *testing.T) {
	err := fmt.Errorf("rename /a/b: %w", filer_pb.ErrNotFound)
	if got := renameErrno(err); got != int32(syscall.ENOENT) {
		t.Fatalf("renameErrno(%v) = %d, want ENOENT", err, got)
	}
}
