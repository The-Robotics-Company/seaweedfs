package weed_server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// writePeerLogFile stores a log file of another filer on the shared store, as
// that filer's flush would: named for the minute of its first entry by the
// writer's own clock.
func (h *subscribeHarness) writePeerLogFile(filerId string, entries ...*filer_pb.LogEntry) {
	var data []byte
	for _, e := range entries {
		b, err := e.MarshalVT()
		if err != nil {
			h.t.Fatal(err)
		}
		size := make([]byte, 4)
		util.Uint32toBytes(size, uint32(len(b)))
		data = append(append(data, size...), b...)
	}
	start := time.Unix(0, entries[0].TsNs).UTC()
	path := util.FullPath(fmt.Sprintf("%s/%04d-%02d-%02d/%02d-%02d.%s", filer.SystemLogDir,
		start.Year(), start.Month(), start.Day(), start.Hour(), start.Minute(), filerId))
	entry := &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: time.Now(), Mtime: time.Now(), Mode: 0644},
		Chunks:   []*filer_pb.FileChunk{{FileId: h.vol.put(data), Size: uint64(len(data)), ModifiedTsNs: time.Now().UnixNano()}},
	}
	if err := h.f.CreateEntry(context.Background(), entry, nil, false, false, nil, false, 255); err != nil {
		h.t.Fatal(err)
	}
}

// On a shared store the log directory holds every filer's files, and the local
// stream's disk pass reads them all. A peer whose clock runs ahead, by a step
// or just a later flush, leaves a file whose newest entry is past events this
// filer still holds only in memory; the memory pass must start below those,
// not at the peer's entry, or they never reach the subscriber, and must not
// deliver them twice.
func TestSubscribeLoop_PeerLogFileAheadKeepsOwnMemoryEvents(t *testing.T) {
	for _, chunks := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunks=%v", chunks), func(t *testing.T) {
			h := newSubscribeHarness(t)
			first := h.f.StampMetaLogInflightForTest()
			h.f.DoneMetaLogInflightForTest(first)
			ts := func(d time.Duration) int64 { return first + int64(time.Millisecond) + int64(d) }

			h.append(ts(0))
			h.f.LocalMetaLogBuffer.ForceFlush()
			h.writePeerLogFile("0000beef", testEvent(ts(5*time.Minute), "peer-ahead"))
			own := []int64{ts(time.Second), ts(2 * time.Second)}
			for _, tsNs := range own {
				h.append(tsNs)
			}

			r := h.subscribe(0, func(req *filer_pb.SubscribeMetadataRequest) { req.ClientSupportsMetadataChunks = chunks })
			// Inline, a chunk client gets the memory pass alone; the others get
			// this filer's flushed event first. The peer's entry is its own
			// stream's to deliver.
			want := own
			if !chunks {
				want = append([]int64{ts(0)}, own...)
			}
			waitForEvents(t, r, want, 3*time.Second)
		})
	}
}

// A restarted filer has flushed nothing yet, so its flush claim is empty; its
// previous process's log, in files under another id, is all below this
// process's first stamp and must still be read from disk before the memory
// pass serves the new events.
func TestSubscribeLoop_PreviousProcessLogBeforeFirstFlush(t *testing.T) {
	h := newSubscribeHarness(t)
	first := h.f.StampMetaLogInflightForTest()
	h.f.DoneMetaLogInflightForTest(first)

	previous := first - int64(10*time.Second)
	h.writePeerLogFile("0000beef", testEvent(previous, "previous-process"))
	own := []int64{first + int64(time.Millisecond), first + int64(2*time.Millisecond)}
	for _, tsNs := range own {
		h.append(tsNs)
	}

	r := h.subscribe(0, nil)
	waitForEvents(t, r, append([]int64{previous}, own...), 3*time.Second)
}
