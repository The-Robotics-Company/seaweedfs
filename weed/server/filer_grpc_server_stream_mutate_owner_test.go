package weed_server

import (
	"context"
	"syscall"
	"testing"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// recordingMutateStream keeps what the handler sends.
type recordingMutateStream struct {
	grpc.BidiStreamingServer[filer_pb.StreamMutateEntryRequest, filer_pb.StreamMutateEntryResponse]
	sent []*filer_pb.StreamMutateEntryResponse
}

func (s *recordingMutateStream) Context() context.Context { return context.Background() }

func (s *recordingMutateStream) Send(r *filer_pb.StreamMutateEntryResponse) error {
	s.sent = append(s.sent, r)
	return nil
}

// A streamed create whose write owner cannot be reached answers EAGAIN, which
// the mount retries until the owner is back or replaced, not the EIO of a
// failed create.
func TestStreamCreateUnreachableOwnerIsEAGAIN(t *testing.T) {
	fs, _ := createRouteServer(t)
	stream := &recordingMutateStream{}
	err := fs.handleStreamMutateRequest(&syncStream{stream: stream}, &filer_pb.StreamMutateEntryRequest{
		RequestId: 1,
		Request:   &filer_pb.StreamMutateEntryRequest_CreateRequest{CreateRequest: createReq(peerOwnedName(t, fs), true)},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(stream.sent) != 1 {
		t.Fatalf("%d responses, want 1", len(stream.sent))
	}
	if out := stream.sent[0]; out.Error == "" || syscall.Errno(out.Errno) != syscall.EAGAIN {
		t.Fatalf("response error %q errno %v, want the owner's failure with EAGAIN", out.Error, syscall.Errno(out.Errno))
	}
}
