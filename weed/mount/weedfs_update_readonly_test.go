package mount

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A filer refuses an update that grows a file in a read-only path (a truncate
// up in a path locked over its quota) with the read-only verdict as bare text,
// over unary gRPC and over the mutation stream. saveEntry must return EDQUOT,
// as for a refused create, and not retry it.
func TestUpdateReadOnlyRefusalIsEDQUOT(t *testing.T) {
	req := &filer_pb.UpdateEntryRequest{Directory: "/locked", Entry: &filer_pb.Entry{Name: "g.txt"}}
	verdict := fmt.Errorf("%w: /locked/g.txt", filer_pb.ErrReadOnly).Error()
	for name, err := range map[string]error{
		"unary":  status.Error(codes.Unknown, verdict),
		"stream": &streamMutateError{msg: verdict, errno: syscall.EIO},
	} {
		t.Run(name, func(t *testing.T) {
			got := fmt.Errorf("UpdateEntry dir /locked/g.txt: %w", updateReadOnlyVerdict(req, err))
			if !errors.Is(got, filer_pb.ErrReadOnly) {
				t.Fatalf("%v: not the read-only verdict", got)
			}
			if code := grpcErrorToFuseStatus(got); code != readOnlyStatus {
				t.Fatalf("status %v, want EDQUOT", code)
			}
			if isRetryableFilerError(got) {
				t.Fatalf("%v: retried", got)
			}
		})
	}
	other := status.Error(codes.Unavailable, "filer down")
	if got := updateReadOnlyVerdict(req, other); got != other {
		t.Fatalf("other error changed: %v", got)
	}
}
