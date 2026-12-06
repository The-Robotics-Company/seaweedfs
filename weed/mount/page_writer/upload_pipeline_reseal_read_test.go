package page_writer

import (
	"bytes"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A chunk sealed again while its earlier seal is still uploading keeps the
// earlier seal's bytes readable: until that upload attaches its chunk, the
// buffer is the only copy a reader can reach, and without it the read serves
// the stored bytes those writes replaced (fsx READ BAD DATA, qual-integrity
// 2026-12-06).
func TestMaybeReadDataAtKeepsEarlierSealOfReplacedIndex(t *testing.T) {
	const cs int64 = 1024
	gate := make(chan struct{})
	saved := make(chan int64, 4)
	save := func(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
		<-gate
		saved <- size
		cleanupFn()
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), cs, save, 16, "", nil)
	defer func() {
		close(gate)
		<-saved
		<-saved
		up.FlushAll()
		up.Shutdown()
	}()

	// The first write fills the chunk, which seals it; its upload waits.
	if _, err := up.SaveDataAt(bytes.Repeat([]byte("a"), int(cs)), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	// A later write lands in a fresh chunk at the same index, sealed in turn
	// as a flush or eviction would, before the first upload finished.
	if _, err := up.SaveDataAt([]byte("bbbb"), 0, false, 2); err != nil {
		t.Fatal(err)
	}
	up.chunksLock.Lock()
	up.moveToSealed(up.writableChunks[0], 0)
	up.chunksLock.Unlock()

	p := make([]byte, cs)
	maxStop, err := up.MaybeReadDataAt(p, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte("bbbb"), bytes.Repeat([]byte("a"), int(cs)-4)...)
	if maxStop != cs || !bytes.Equal(p, want) {
		t.Fatalf("read = %d bytes %q...; want %d bytes %q...", maxStop, p[:8], cs, want[:8])
	}
}

// A later seal that finishes uploading first stays indexed while the earlier
// one uploads: readers lay the earlier seal's bytes over the stored chunks,
// and the later seal's bytes must still cover them there.
func TestMaybeReadDataAtKeepsLaterSealOverEarlierUpload(t *testing.T) {
	const cs int64 = 1024
	firstGate := make(chan struct{})
	attached := make(chan int64, 4)
	save := func(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
		if size == cs {
			<-firstGate
		}
		attached <- size
		cleanupFn()
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), cs, save, 16, "", nil)
	defer func() {
		close(firstGate)
		<-attached
		up.FlushAll()
		up.Shutdown()
	}()

	if _, err := up.SaveDataAt(bytes.Repeat([]byte("a"), int(cs)), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := up.SaveDataAt([]byte("bbbb"), 0, false, 2); err != nil {
		t.Fatal(err)
	}
	up.chunksLock.Lock()
	up.moveToSealed(up.writableChunks[0], 0)
	up.chunksLock.Unlock()
	if size := <-attached; size != 4 {
		t.Fatalf("attached %d bytes first; want the later seal's 4", size)
	}
	// Give the later upload time to unindex what it may: it does so right
	// after it counts itself done. A fixed pipeline reads the same either way.
	waitUploaders(t, up, 1)
	time.Sleep(50 * time.Millisecond)

	p := make([]byte, cs)
	if _, err := up.MaybeReadDataAt(p, 0, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p[:8], []byte("bbbbaaaa")) {
		t.Fatalf("read %q...; want %q...", p[:8], "bbbbaaaa")
	}
}

func waitUploaders(t *testing.T, up *UploadPipeline, n int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(&up.uploaderCount) != n {
		if time.Now().After(deadline) {
			t.Fatalf("uploaders = %d; want %d", atomic.LoadInt32(&up.uploaderCount), n)
		}
		time.Sleep(time.Millisecond)
	}
}
