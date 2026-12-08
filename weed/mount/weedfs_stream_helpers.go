package mount

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/status"
)

// streamCreateEntry routes a CreateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, _, err := wfs.streamCreateEntryTracked(ctx, req)
	return resp, err
}

// streamCreateEntryTracked is streamCreateEntry that also reports whether an
// attempt failed without the filer's verdict: that attempt may have stored the
// entry, which a later attempt then finds. A create the filer routes to the
// path's write owner keeps retrying an unreachable filer for routedCreateWait.
func (wfs *WFS) streamCreateEntryTracked(ctx context.Context, req *filer_pb.CreateEntryRequest) (resp *filer_pb.CreateEntryResponse, unanswered bool, err error) {
	send := func() error {
		var lost bool
		resp, lost, err = wfs.streamCreateEntryOnce(ctx, req)
		unanswered = unanswered || lost
		return err
	}
	if !isRoutedCreate(req) {
		return resp, unanswered, send()
	}
	return resp, unanswered, retryRoutedCreate(ctx, send)
}

// streamCreateEntryOnce is one try over the stream, then over unary calls.
func (wfs *WFS) streamCreateEntryOnce(ctx context.Context, req *filer_pb.CreateEntryRequest) (resp *filer_pb.CreateEntryResponse, unanswered bool, err error) {
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.CreateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) && !writeOwnerUnreachable(err) {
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

// writeOwnerUnreachable reports a stream create the filer failed because the
// path's write owner did not answer: the unary fallback retries it. The request
// may have reached the owner.
func writeOwnerUnreachable(err error) bool {
	var streamErr *streamMutateError
	return errors.As(err, &streamErr) && streamErr.errno == syscall.EAGAIN
}

// isRoutedCreate reports a create the filer forwards to the path's write owner,
// whose per-path lock arbitrates it cluster-wide.
func isRoutedCreate(req *filer_pb.CreateEntryRequest) bool {
	return req.OExcl || len(req.GetCondition().GetClauses()) > 0
}

// routedCreateWait bounds how long a routed create retries an unreachable
// filer. Every filer forwards it to the path's write owner, so while that owner
// is down no filer can serve it, and the filer-wide retry gives up within
// seconds. A killed owner is restarted by systemd, or leaves the ring once the
// master sees it gone, well within this.
var (
	routedCreateWait       = 45 * time.Second
	routedCreateRetryPause = time.Second
)

// retryRoutedCreate runs send until it ends in other than a transient filer
// failure, or routedCreateWait has passed.
func retryRoutedCreate(ctx context.Context, send func() error) error {
	deadline := time.Now().Add(routedCreateWait)
	for {
		err := send()
		if err == nil || !isRetryableFilerCall(err) || ctx.Err() != nil {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		glog.V(1).Infof("routed create: retrying for %v: %v", remaining.Round(time.Second), err)
		pause := routedCreateRetryPause
		if pause > remaining {
			pause = remaining
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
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
