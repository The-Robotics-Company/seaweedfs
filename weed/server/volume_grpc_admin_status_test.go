package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// VolumeStatus says why a volume is read-only, so the shell can undo a
// temporary mark exactly instead of reloading the volume.
func TestVolumeStatusReportsReadOnlyReasons(t *testing.T) {
	const vid = needle.VolumeId(7)
	for _, tc := range []struct {
		name string
		mark func(*storage.Store) error
		want *volume_server_pb.VolumeStatusResponse
	}{
		{"writable", func(*storage.Store) error { return nil }, &volume_server_pb.VolumeStatusResponse{}},
		{"readonly", func(s *storage.Store) error { return s.MarkVolumeReadonly(vid, false, false) }, &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, NoWriteOrDelete: true}},
		{"readonly can delete", func(s *storage.Store) error { return s.MarkVolumeReadonly(vid, true, false) }, &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, NoWriteCanDelete: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newVolumeCopyTestStore(t, t.TempDir())
			if err := store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatal(err)
			}
			if err := tc.mark(store); err != nil {
				t.Fatal(err)
			}
			got, err := (&VolumeServer{store: store}).VolumeStatus(context.Background(), &volume_server_pb.VolumeStatusRequest{VolumeId: uint32(vid)})
			if err != nil {
				t.Fatal(err)
			}
			if got.IsReadOnly != tc.want.IsReadOnly || got.NoWriteOrDelete != tc.want.NoWriteOrDelete || got.NoWriteCanDelete != tc.want.NoWriteCanDelete || got.DiskSpaceLow != tc.want.DiskSpaceLow {
				t.Fatalf("want read-only %v, reasons %v/%v/%v; got %v, reasons %v/%v/%v", tc.want.IsReadOnly, tc.want.NoWriteOrDelete, tc.want.NoWriteCanDelete, tc.want.DiskSpaceLow, got.IsReadOnly, got.NoWriteOrDelete, got.NoWriteCanDelete, got.DiskSpaceLow)
			}
		})
	}
}
