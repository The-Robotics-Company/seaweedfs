package filer

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// errFilerDied stands for a filer killed between a delete's two writes.
var errFilerDied = errors.New("filer died")

// sqlStore has transactions that commit whatever they wrote, as the SQL
// stores' do; dying, it fails the write of one hard link record.
type sqlStore struct {
	*versionedStore
	record HardLinkId
	dying  bool
}

func (s *sqlStore) RefusesConflictingCommits() bool { return false }
func (s *sqlStore) IsolatesTransactions() bool      { return true }

func (s *sqlStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if s.dying && bytes.Equal(key, s.record) {
		return errFilerDied
	}
	return s.versionedStore.KvPut(ctx, key, value)
}

// A filer dies after it deleted a name of a hard-linked file and before it
// took the name off the count. The name and the count go together: the name
// is still there, the client's delete sent again takes it off, and the
// record goes with the file's last name. Deleted alone, the name left the
// count one too high for good, and the record and chunks outlived the file.
func TestUnlinkDeletesTheNameAndCountsItOffTogether(t *testing.T) {
	store := &sqlStore{versionedStore: newVersionedStore()}
	id := linkedFile(t, store.stubFilerStore, "/d/x", "/d/y")
	store.record = id
	wrapper := countingWrapper(store)
	ctx := context.Background()

	store.dying = true
	require.Error(t, wrapper.DeleteEntry(ctx, "/d/x"))
	_, err := wrapper.FindEntry(ctx, "/d/x")
	require.NoError(t, err, "the name went without its count")
	require.Equal(t, int32(2), linkCount(t, store.stubFilerStore, id))

	store.dying = false
	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/x"))
	require.Equal(t, int32(1), linkCount(t, store.stubFilerStore, id))
	checkNames(t, wrapper, 1, "/d/y")
	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/y"))
	require.Equal(t, int32(0), linkCount(t, store.stubFilerStore, id), "the record outlived the file's last name")
}
