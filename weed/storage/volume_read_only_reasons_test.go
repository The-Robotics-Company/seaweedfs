package storage

import (
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func newReasonsTestVolume(t *testing.T) (*Store, needle.VolumeId) {
	t.Helper()
	store := newSingleDirStore(t, t.TempDir())
	const vid = needle.VolumeId(7)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	return store, vid
}

// VolumeStatus reports these reasons, and the shell undoes a temporary
// readonly mark from them.
func TestReadOnlyReasons(t *testing.T) {
	for _, tc := range []struct {
		name                                                      string
		set                                                       func(*Store, needle.VolumeId)
		readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow bool
	}{
		{"writable", func(*Store, needle.VolumeId) {}, false, false, false, false},
		{"readonly", func(s *Store, vid needle.VolumeId) { require.NoError(t, s.MarkVolumeReadonly(vid, false, false)) }, true, true, false, false},
		{"readonly can delete", func(s *Store, vid needle.VolumeId) { require.NoError(t, s.MarkVolumeReadonly(vid, true, false)) }, true, false, true, false},
		{"disk space low", func(s *Store, _ needle.VolumeId) { s.Locations[0].isDiskSpaceLow.Store(true) }, true, false, false, true},
		// an unavailable volume refuses all I/O, so a restore must leave it alone
		{"io unavailable", func(s *Store, vid needle.VolumeId) { s.GetVolume(vid).markIoUnavailable(errors.New("bad index")) }, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, vid := newReasonsTestVolume(t)
			tc.set(store, vid)
			readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow := store.GetVolume(vid).ReadOnlyReasons()
			require.Equal(t, []bool{tc.readOnly, tc.noWriteOrDelete, tc.noWriteCanDelete, tc.diskSpaceLow}, []bool{readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow})
		})
	}
}

// The shell freezes a replica with an unpersisted readonly mark and restores
// a can-delete replica by marking it can-delete again, also unpersisted. That
// brings back the reasons and leaves the persisted can-delete .vif as it was.
func TestUnpersistedFreezeRestoresPersistedCanDelete(t *testing.T) {
	store, vid := newReasonsTestVolume(t)
	n := newRandomNeedle(1)
	_, err := store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)
	require.NoError(t, store.MarkVolumeReadonly(vid, true, true))
	v := store.GetVolume(vid)
	vif, err := os.ReadFile(v.FileName(".vif"))
	require.NoError(t, err)

	require.NoError(t, store.MarkVolumeReadonly(vid, false, false))
	_, noWriteOrDelete, _, _ := v.ReadOnlyReasons()
	require.True(t, noWriteOrDelete, "the freeze must block deletes")

	require.NoError(t, store.MarkVolumeReadonly(vid, true, false))
	readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow := v.ReadOnlyReasons()
	require.Equal(t, []bool{true, false, true, false}, []bool{readOnly, noWriteOrDelete, noWriteCanDelete, diskSpaceLow})
	after, err := os.ReadFile(v.FileName(".vif"))
	require.NoError(t, err)
	require.Equal(t, string(vif), string(after), "freeze and restore must not rewrite the .vif")
	_, err = store.DeleteVolumeNeedle(vid, n, false)
	require.NoError(t, err, "deletes must land again after the restore")
}
