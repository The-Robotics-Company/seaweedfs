package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
)

// A lease copied to a filer whose clock differs from its primary's by minutes
// must expire on the receiver after the time left on the primary, not at the
// primary's absolute expiry read on the receiver's clock.
func TestDlmLeaseCopiesExpireOnReceiverClock(t *testing.T) {
	const ttl = 30 * time.Second
	for _, offset := range []time.Duration{-5 * time.Minute, 5 * time.Minute} {
		for _, tc := range []struct {
			name string
			send func(fs *FilerServer, senderNow time.Time) error
		}{
			{"replicate", func(fs *FilerServer, senderNow time.Time) error {
				_, err := fs.ReplicateLock(context.Background(), replicateLockRequest("key", senderNow.Add(ttl).UnixNano(), "lease/secret", "", "holder", 7, 1, false, senderNow))
				return err
			}},
			{"transfer", func(fs *FilerServer, senderNow time.Time) error {
				lock := &lock_manager.Lock{Key: "key", Token: "lease/secret", ExpiredAtNs: senderNow.Add(ttl).UnixNano(), Owner: "holder", Generation: 7, Seq: 1}
				_, err := fs.TransferLocks(context.Background(), transferLocksRequest(lock, senderNow))
				return err
			}},
		} {
			t.Run(tc.name+" sender clock "+offset.String(), func(t *testing.T) {
				fs := &FilerServer{option: &FilerOption{Host: "receiver:8888"}, filer: &filer.Filer{Dlm: lock_manager.NewDistributedLockManager("receiver:8888")}}
				fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{"receiver:8888"}, 0)
				before := time.Now()
				require.NoError(t, tc.send(fs, before.Add(offset)))
				lock, found := fs.filer.Dlm.GetLock("key")
				require.True(t, found, "a live lease must survive the copy")
				expires := time.Unix(0, lock.ExpiredAtNs)
				require.WithinRange(t, expires, before.Add(ttl), time.Now().Add(ttl))
			})
		}
	}
}

// A filer that predates remaining_ns sends only the absolute expiry, which
// the receiver keeps as before.
func TestDlmLeaseCopyFromOlderFilerKeepsAbsoluteExpiry(t *testing.T) {
	fs := &FilerServer{filer: &filer.Filer{Dlm: lock_manager.NewDistributedLockManager("backup:8888")}}
	expires := time.Now().Add(time.Minute).UnixNano()
	_, err := fs.ReplicateLock(context.Background(), &filer_pb.ReplicateLockRequest{
		Name: "key", RenewToken: "lease/secret", ExpiredAtNs: expires, Owner: "holder", Generation: 7, Seq: 1,
	})
	require.NoError(t, err)
	lock, found := fs.filer.Dlm.GetLock("key")
	require.True(t, found)
	require.Equal(t, expires, lock.ExpiredAtNs)
}
