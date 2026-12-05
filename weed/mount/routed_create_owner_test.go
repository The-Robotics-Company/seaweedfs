package mount

import (
	"context"
	"errors"
	"io"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ownerDownMessage is how a filer reports a routed create whose write owner
// it cannot dial.
const ownerDownMessage = `rpc error: code = Unavailable desc = connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.2:18888: connect: connection refused"`

// ownerDownFiler is a filer whose routed creates fail for the first down sends,
// as while the path's write owner restarts: unary calls with the forward's
// Unavailable status, the mutation stream with EAGAIN.
type ownerDownFiler struct {
	filer_pb.SeaweedFilerServer
	mu   sync.Mutex
	down int
}

func (s *ownerDownFiler) ownerDown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down--
	return s.down >= 0
}

func (s *ownerDownFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if s.ownerDown() {
		return nil, status.Error(codes.Unavailable, ownerDownMessage)
	}
	return s.SeaweedFilerServer.CreateEntry(ctx, r)
}

func (s *ownerDownFiler) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		r := req.GetCreateRequest()
		if r == nil {
			return status.Error(codes.Unimplemented, "creates only")
		}
		out := &filer_pb.StreamMutateEntryResponse{RequestId: req.RequestId, IsLast: true}
		resp := &filer_pb.CreateEntryResponse{Error: ownerDownMessage}
		out.Error, out.Errno = ownerDownMessage, int32(syscall.EAGAIN)
		if !s.ownerDown() {
			resp, _ = s.SeaweedFilerServer.CreateEntry(stream.Context(), r)
			out.Error, out.Errno = "", 0
		}
		out.Response = &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: resp}
		if err := stream.Send(out); err != nil {
			return err
		}
	}
}

// shortFilerRetries makes one filer-wide retry pass a single call, as a pass
// that ran out before the owner came back, and the routed create's own wait
// pause briefly.
func shortFilerRetries(t *testing.T, wait time.Duration) {
	prevRetry, prevWait, prevPause := util.RetryWaitTime, routedCreateWait, routedCreateRetryPause
	util.RetryWaitTime = 1001 * time.Millisecond
	routedCreateWait, routedCreateRetryPause = wait, 10*time.Millisecond
	t.Cleanup(func() {
		util.RetryWaitTime, routedCreateWait, routedCreateRetryPause = prevRetry, prevWait, prevPause
	})
}

func mkdirIn() *fuse.MkdirIn {
	return &fuse.MkdirIn{
		InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Mode:     0o755,
	}
}

// A mkdir waits out a restart of its path's write owner, through which every
// filer routes it, instead of failing with EIO once one filer-wide retry pass
// is over; it still fails once routedCreateWait has passed.
func TestMkdirWaitsOutWriteOwnerRestart(t *testing.T) {
	for _, via := range []string{"unary", "stream", "owner-gone"} {
		t.Run(via, func(t *testing.T) {
			wait := time.Minute
			down := 2
			if via == "owner-gone" {
				wait, down = 1500*time.Millisecond, 1<<20
			}
			shortFilerRetries(t, wait)
			fake := newExclusiveCreateFiler()
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, &ownerDownFiler{SeaweedFilerServer: fake, down: down})
			if via == "stream" {
				wfs.streamMutate = newStreamMutateMux(wfs)
				t.Cleanup(wfs.streamMutate.Close)
			}
			out := &fuse.EntryOut{}
			st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "d", out)
			if via == "owner-gone" {
				if st != fuse.EIO {
					t.Fatalf("Mkdir with the owner gone = %v, want EIO", st)
				}
				return
			}
			if st != fuse.OK {
				t.Fatalf("Mkdir = %v, want OK once the owner is back", st)
			}
			if stored := fake.stored("/d"); stored == nil || !stored.IsDirectory || stored.Attributes.Inode != out.Ino {
				t.Fatalf("stored %v, made inode %d", stored, out.Ino)
			}
		})
	}
}

// A mkdir whose first attempt the owner stored but whose reply was lost makes
// the directory, instead of failing with EEXIST on its own retry; a peer's
// directory at the name still fails it.
func TestMkdirLostReply(t *testing.T) {
	for _, name := range []string{"own", "peer"} {
		t.Run(name, func(t *testing.T) {
			shortFilerRetries(t, time.Minute)
			fake := newExclusiveCreateFiler()
			filer := &lostReplyFiler{SeaweedFilerServer: fake}
			if name == "peer" {
				filer.peer = func(r *filer_pb.CreateEntryRequest) {
					fake.mu.Lock()
					defer fake.mu.Unlock()
					peer := proto.Clone(r.Entry).(*filer_pb.Entry)
					peer.Attributes.MtimeNs++
					fake.entries[util.FullPath("/").Child(r.Entry.Name)] = peer
				}
			}
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, filer)
			out := &fuse.EntryOut{}
			st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "d", out)
			if name == "peer" {
				if st != fuse.Status(syscall.EEXIST) {
					t.Fatalf("Mkdir over a peer's directory = %v, want EEXIST", st)
				}
				return
			}
			if st != fuse.OK {
				t.Fatalf("Mkdir = %v, want OK: the directory stored is its own", st)
			}
			if stored := fake.stored("/d"); stored == nil || stored.Attributes.Inode != out.Ino {
				t.Fatalf("stored %v, made inode %d", stored, out.Ino)
			}
		})
	}
}

// The stream reports a create whose write owner was unreachable apart from
// other failures, so that it is retried.
func TestStreamCreateWriteOwnerUnreachable(t *testing.T) {
	for _, tc := range []struct {
		errno syscall.Errno
		want  bool
	}{{syscall.EAGAIN, true}, {syscall.EIO, false}} {
		resp := &filer_pb.StreamMutateEntryResponse{
			Error: ownerDownMessage,
			Errno: int32(tc.errno),
			Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{
				CreateResponse: &filer_pb.CreateEntryResponse{Error: ownerDownMessage},
			},
		}
		_, err := createEntryFromResponse(resp, &filer_pb.CreateEntryRequest{Directory: "/", Entry: &filer_pb.Entry{Name: "d"}})
		if err == nil || writeOwnerUnreachable(err) != tc.want || errors.Is(err, ErrStreamTransport) {
			t.Fatalf("errno %v: err %v, writeOwnerUnreachable %v, want %v", tc.errno, err, writeOwnerUnreachable(err), tc.want)
		}
	}
}
