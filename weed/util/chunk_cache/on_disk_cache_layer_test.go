package chunk_cache

import (
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// A rotation whose reset cannot reopen the oldest cache file, as when the
// cache disk is full, must leave the layer usable: the volume it shut down
// is gone from the layer, so lookups, reads and later writes skip it.
func TestOnDiskCacheLayerFailedReset(t *testing.T) {
	dir := t.TempDir()
	layer := NewOnDiskCacheLayer(dir, "c", 2*4096, 2, nil)
	if len(layer.diskCaches) != 2 {
		t.Fatalf("%d cache volumes, want 2", len(layer.diskCaches))
	}
	data := make([]byte, 3000)
	layer.setChunk(types.NeedleId(1), data)

	// The oldest volume's .dat becomes a directory, so reopening it fails.
	oldest := layer.diskCaches[len(layer.diskCaches)-1].fileName + ".dat"
	if err := os.Remove(oldest); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(oldest, 0o755); err != nil {
		t.Fatal(err)
	}
	layer.setChunk(types.NeedleId(2), data) // past the newest volume's limit: rotates

	if len(layer.diskCaches) != 1 {
		t.Errorf("%d cache volumes after the failed reset, want 1", len(layer.diskCaches))
	}
	buf := make([]byte, len(data))
	if n, err := layer.readChunkAt(buf, types.NeedleId(1), 0); n != len(data) || err != nil {
		t.Errorf("read of the chunk kept: %d, %v", n, err)
	}
	layer.readChunkAt(buf, types.NeedleId(3), 0)
	layer.setChunk(types.NeedleId(3), data)
	layer.shutdown()
}
