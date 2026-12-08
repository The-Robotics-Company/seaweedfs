package mount

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/status"
)

// streamCreateEntry routes a CreateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.CreateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, err // success or application error — don't retry
		}
		glog.V(1).Infof("streamCreateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
	}
	var resp *filer_pb.CreateEntryResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = filer_pb.CreateEntryWithResponse(ctx, client, req)
		return err
	})
	return resp, err
}

// streamUpdateEntry routes an UpdateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamUpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.UpdateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, updateReadOnlyVerdict(req, err)
		}
		glog.V(1).Infof("streamUpdateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
	}
	var resp *filer_pb.UpdateEntryResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = client.UpdateEntry(ctx, req)
		return err
	})
	return resp, updateReadOnlyVerdict(req, err)
}

// updateReadOnlyVerdict returns err as the read-only verdict when the filer
// refused the update under a read-only rule (it grows a file in a path locked
// over its quota). The filer sends that refusal as bare text, over the stream
// as over unary gRPC, as no update response carries an error code; matched, it
// maps to EDQUOT like a refused create and is not retried.
func updateReadOnlyVerdict(req *filer_pb.UpdateEntryRequest, err error) error {
	if err == nil || errors.Is(err, filer_pb.ErrReadOnly) {
		return err
	}
	msg := err.Error()
	var sme *streamMutateError
	if errors.As(err, &sme) {
		msg = sme.msg
	} else if st, ok := status.FromError(err); ok {
		msg = st.Message()
	}
	if readOnly := filer_pb.LegacyReadOnlyError(msg); readOnly != nil {
		return fmt.Errorf("UpdateEntry %s/%s: %w", req.GetDirectory(), req.GetEntry().GetName(), readOnly)
	}
	return err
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
