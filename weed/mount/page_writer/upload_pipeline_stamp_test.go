package page_writer

import (
	"bytes"
	"io"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A write that completes a chunk seals it together with the older bytes next
// to it, and the next write over those older bytes lands in a fresh chunk at
// the same index. Both upload; where they overlap, the later stamp must be the
// later write's, whatever stamp its caller took: a writer stamps its write
// before it holds the file handle, so a write can land after one stamped
// later.
func TestSaveDataAtStampsWritesInTheOrderTheyLand(t *testing.T) {
	type saved struct {
		offset int64
		data   []byte
		tsNs   int64
	}
	var mu sync.Mutex
	var uploads []saved
	save := func(r io.Reader, offset, _ int64, tsNs int64, cleanup func()) {
		defer cleanup()
		data, _ := io.ReadAll(r)
		mu.Lock()
		defer mu.Unlock()
		uploads = append(uploads, saved{offset, data, tsNs})
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(2), 1024, save, 16, "", nil)
	defer up.Shutdown()

	write := func(b byte, off, size, tsNs int64) {
		t.Helper()
		if n, err := up.SaveDataAt(bytes.Repeat([]byte{b}, int(size)), off, true, tsNs); err != nil || n != int(size) {
			t.Fatalf("SaveDataAt(%c, %d) = %d, %v", b, off, n, err)
		}
	}
	write('o', 512, 512, 100) // older bytes in the chunk's tail
	write('a', 0, 512, 300)   // completes the chunk: sealed with the older bytes
	write('b', 512, 512, 200) // stamped before 'a', lands after it
	up.FlushAll()

	mu.Lock()
	defer mu.Unlock()
	// Apply the uploads as chunks resolve: by stamp, the later one on top.
	slices.SortStableFunc(uploads, func(x, y saved) int { return int(x.tsNs - y.tsNs) })
	got := make([]byte, 1024)
	for _, u := range uploads {
		copy(got[u.offset:], u.data)
	}
	if want := append(bytes.Repeat([]byte{'a'}, 512), bytes.Repeat([]byte{'b'}, 512)...); !bytes.Equal(got, want) {
		t.Fatalf("stored [512,1024) = %q..., want the last write's bytes; uploads stamped %v", got[512:520], func() (ts []int64) {
			for _, u := range uploads {
				ts = append(ts, u.tsNs)
			}
			return
		}())
	}
}
