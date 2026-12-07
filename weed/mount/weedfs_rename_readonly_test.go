package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// readOnlyRenameFiler refuses every rename as a filer does one into a
// read-only path, over the mutation stream and over StreamRenameEntry.
type readOnlyRenameFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	renames atomic.Int32
}

const readOnlyRenameRefusal = "read only: /locked/f"

func (f *readOnlyRenameFiler) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		f.renames.Add(1)
		if err := stream.Send(&filer_pb.StreamMutateEntryResponse{
			RequestId: req.RequestId,
			IsLast:    true,
			Response:  &filer_pb.StreamMutateEntryResponse_RenameResponse{RenameResponse: &filer_pb.StreamRenameEntryResponse{}},
			Error:     readOnlyRenameRefusal,
			Errno:     int32(syscall.EIO),
		}); err != nil {
			return err
		}
	}
}

func (f *readOnlyRenameFiler) StreamRenameEntry(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	f.renames.Add(1)
	return fmt.Errorf("%w: /locked/f", filer_pb.ErrReadOnly)
}

// A rename the filer refuses into a read-only path reaches the kernel as
// EDQUOT, like a create there, over the mutation stream and the unary
// fallback alike, and is not retried: the lock holds until the path is back
// under its quota. EIO would read as a filer failure.
func TestRenameIntoReadOnlyPathFailsWithEDQUOT(t *testing.T) {
	for _, streamed := range []bool{true, false} {
		t.Run(fmt.Sprintf("streamed=%v", streamed), func(t *testing.T) {
			fake := &readOnlyRenameFiler{}
			wfs := newInvalidateTestWFS(t)
			wfs.filerCallTimeout = 5 * time.Second
			wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
			atomic.StoreInt32(&wfs.option.filerIndex, 0)
			if streamed {
				wfs.streamMutate = newStreamMutateMux(wfs)
				t.Cleanup(wfs.streamMutate.Close)
			}

			var newPathLock *cluster.LiveLock
			err := wfs.doRename(context.Background(), &filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/free",
				OldName:      "f",
				NewDirectory: "/locked",
				NewName:      "f",
			}, util.FullPath("/free/f"), util.FullPath("/locked/f"), &newPathLock)
			if !errors.Is(err, filer_pb.ErrReadOnly) {
				t.Fatalf("doRename: %v, want ErrReadOnly", err)
			}
			if got := renameErrorToFuseStatus(err); got != fuse.Status(syscall.EDQUOT) {
				t.Fatalf("rename status = %v, want EDQUOT", got)
			}
			if n := fake.renames.Load(); n != 1 {
				t.Fatalf("filer saw %d renames, want 1", n)
			}
		})
	}
}
