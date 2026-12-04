package mount

import (
	"context"
	"errors"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// streamCreateEntry routes a CreateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, _, err := wfs.streamCreateEntryTracked(ctx, req)
	return resp, err
}

// streamCreateEntryTracked is streamCreateEntry that also reports whether an
// attempt failed without the filer's verdict: that attempt may have stored the
// entry, which a later attempt then finds.
func (wfs *WFS) streamCreateEntryTracked(ctx context.Context, req *filer_pb.CreateEntryRequest) (resp *filer_pb.CreateEntryResponse, unanswered bool, err error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.CreateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, false, err // success or application error — don't retry
		}
		glog.V(1).Infof("streamCreateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
		unanswered = true
	}
	err = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var callErr error
		resp, callErr = filer_pb.CreateEntryWithResponse(ctx, client, req)
		unanswered = unanswered || callErr != nil && !filer_pb.IsFilerVerdict(callErr)
		return callErr
	})
	return resp, unanswered, err
}

// streamUpdateEntry routes an UpdateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamUpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.UpdateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, err
		}
		glog.V(1).Infof("streamUpdateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
	}
	var resp *filer_pb.UpdateEntryResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = client.UpdateEntry(ctx, req)
		return err
	})
	return resp, err
}

// streamDeleteEntry routes a DeleteEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamDeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.DeleteEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, err
		}
		glog.V(1).Infof("streamDeleteEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Name, err)
	}
	var resp *filer_pb.DeleteEntryResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = client.DeleteEntry(ctx, req)
		if err != nil {
			return err
		}
		// A refused delete arrives in the response, as the stream branch above.
		if resp.Error != "" {
			return &streamMutateError{msg: resp.Error, errno: syscall.EIO}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}
