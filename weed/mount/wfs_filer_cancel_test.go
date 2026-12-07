package mount

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// heldFiler answers a lookup of "held" only once released, and any other at once.
type heldFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	release chan struct{}
	held    atomic.Bool
}

func (s *heldFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == "held" {
		s.held.Store(true)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{}}}, nil
}

// A caller whose own context is cancelled (an interrupted FUSE request) must
// not close the cached channel under the other callers of the same filer:
// stress-ng's stressors, interrupted at their timeout, made every lookup of
// the mount fail once with "the client connection is closing" (qual-metadata
// 2026-12-07).
func TestWithFilerClientCallerCancelKeepsSharedChannel(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.filerCallTimeout = 5 * time.Second
	fake := &heldFiler{release: make(chan struct{})}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}

	var attempts atomic.Int32
	bystander := make(chan error, 1)
	go func() {
		bystander <- wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			if attempts.Add(1) > 1 {
				return errors.New("retried: the first attempt failed")
			}
			_, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/d", Name: "held"})
			return err
		})
	}()
	for deadline := time.Now().Add(5 * time.Second); !fake.held.Load(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("bystander lookup never reached the filer")
		}
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	err := wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.LookupEntry(cancelled, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/d", Name: "other"})
		return err
	})
	if err == nil {
		t.Fatal("lookup under a cancelled context succeeded")
	}

	// Let the cancelled caller's teardown, if any, reach the held RPC first.
	time.Sleep(100 * time.Millisecond)
	close(fake.release)
	if err := <-bystander; err != nil || attempts.Load() != 1 {
		t.Fatalf("bystander lookup: %v after %d attempts, want one attempt that kept its channel", err, attempts.Load())
	}
}
