package mount

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type ChunkedDirtyPages struct {
	fh             *FileHandle
	writeWaitGroup sync.WaitGroup
	lastErrLock    sync.Mutex
	lastErr        error
	collection     string
	replication    string
	uploadPipeline *page_writer.UploadPipeline
	hasWrites      bool

	saveDataAsChunk func(util.FullPath) filer.SaveDataAsChunkFunctionType
	destroyed       atomic.Bool
	// attachLock keeps Destroy from landing between the destroyed check and
	// the chunk append, which would put old bytes into the replacing entry.
	attachLock sync.Mutex
}

var (
	_ = page_writer.DirtyPages(&ChunkedDirtyPages{})
)

var errDirtyPagesDiscarded = errors.New("dirty pages discarded")

func newMemoryChunkPages(fh *FileHandle, chunkSize int64) *ChunkedDirtyPages {

	dirtyPages := &ChunkedDirtyPages{
		fh:              fh,
		saveDataAsChunk: fh.wfs.saveDataAsChunk,
	}

	swapFileDir := fh.wfs.option.getUniqueCacheDirForWrite()

	dirtyPages.uploadPipeline = page_writer.NewUploadPipeline(fh.wfs.concurrentWriters, chunkSize,
		dirtyPages.saveChunkedFileIntervalToStorage, fh.wfs.option.ConcurrentWriters, swapFileDir,
		fh.wfs.writeBufferAccountant)

	return dirtyPages
}

func (pages *ChunkedDirtyPages) AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (n int, err error) {
	// A failed chunk upload already dropped its data, so this handle can never
	// flush cleanly. Reject further writes so the writer fails fast instead of
	// pushing the rest of the file through a pipeline that cannot persist it.
	if err := pages.LastError(); err != nil {
		return 0, err
	}
	pages.hasWrites = true

	glog.V(4).Infof("%v memory AddPage [%d, %d)", pages.fh.fh, offset, offset+int64(len(data)))
	return pages.uploadPipeline.SaveDataAt(data, offset, isSequential, tsNs)
}

func (pages *ChunkedDirtyPages) HasWrites() bool {
	return pages.hasWrites
}

func (pages *ChunkedDirtyPages) HasPendingUploads() bool {
	return pages.hasWrites && pages.uploadPipeline.HasPendingUploads()
}

func (pages *ChunkedDirtyPages) FlushData() error {
	if !pages.hasWrites {
		return nil
	}
	pages.uploadPipeline.FlushAll()
	if err := pages.LastError(); err != nil {
		return fmt.Errorf("flush data: %w", err)
	}
	return nil
}

// LastError returns the first chunk upload failure on this handle. It is
// sticky: the failed chunk's data is gone, so the handle stays poisoned.
func (pages *ChunkedDirtyPages) LastError() error {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	return pages.lastErr
}

func (pages *ChunkedDirtyPages) setLastError(err error) {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	if pages.lastErr == nil {
		pages.lastErr = err
	}
}

func (pages *ChunkedDirtyPages) ReadDirtyDataAt(data []byte, startOffset int64, tsNs int64) (maxStop int64) {
	if !pages.hasWrites {
		return
	}
	return pages.uploadPipeline.MaybeReadDataAt(data, startOffset, tsNs)
}

func (pages *ChunkedDirtyPages) saveChunkedFileIntervalToStorage(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {

	defer cleanupFn()

	fileFullPath := pages.fh.FullPath()
	fileName := fileFullPath.Name()
	save := pages.saveDataAsChunk(fileFullPath)
	wfs := pages.fh.wfs
	retryName := "upload"
	if wfs.option.WritebackCache {
		retryName = "writeback upload"
	}
	var chunk *filer_pb.FileChunk
	var chunkFullSince time.Time
	err := util.RetryUntil(retryName+" "+string(fileFullPath), func() (err error) {
		if pages.destroyed.Load() {
			return errDirtyPagesDiscarded
		}
		chunk, err = save(reader, fileName, offset, modifiedTsNs, uint64(size))
		return err
	}, func(err error) bool {
		if wfs.option.StorageFullWait > 0 && isStorageFullError(err) {
			// A handle that already lost a chunk cannot flush cleanly,
			// however long this one waits.
			if pages.destroyed.Load() || pages.LastError() != nil || !wfs.waitForStorage(time.Now(), &chunkFullSince) {
				return false
			}
		} else if !wfs.option.WritebackCache || !isRetryableUploadError(err) || pages.destroyed.Load() {
			// Other failures retry only for a writeback handle: close()
			// already returned, so nothing would see the error and the
			// buffered data is the only copy left.
			return false
		}
		seeker, ok := reader.(io.Seeker)
		if !ok {
			return false
		}
		if _, seekErr := seeker.Seek(0, io.SeekStart); seekErr != nil {
			return false
		}
		glog.Warningf("%v %s [%d,%d) failed, keeping the data and retrying: %v", fileFullPath, retryName, offset, offset+size, err)
		return true
	})
	if err != nil {
		glog.V(0).Infof("%v saveToStorage [%d,%d): %v", fileFullPath, offset, offset+size, err)
		pages.setLastError(err)
		return
	}
	wfs.storageAvailable()
	// Truncation or newer content replaced these pages while they uploaded.
	pages.attachLock.Lock()
	defer pages.attachLock.Unlock()
	if pages.destroyed.Load() {
		glog.V(3).Infof("%v saveToStorage %s [%d,%d): pages discarded, chunk not attached", fileFullPath, chunk.FileId, offset, offset+size)
		return
	}
	pages.fh.AddChunks([]*filer_pb.FileChunk{chunk})
	pages.fh.entryChunkGroup.AddChunk(chunk)
	glog.V(3).Infof("%v saveToStorage %s [%d,%d)", fileFullPath, chunk.FileId, offset, offset+size)

}

// isRetryableUploadError also takes the failures the upload layer reassigns on,
// such as a filer proxy answering 500, but never a read-only verdict.
func isRetryableUploadError(err error) bool {
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return false
	}
	return util.IsTransientError(err) || operation.ShouldReassignUpload(err)
}

// waitForStorage reports whether a chunk upload that failed at now for lack
// of a writable volume should be retried. chunkFullSince is when this chunk
// first failed so, and is set on its first call. A chunk retries for up to
// -storageFullWait from then, but no longer than -storageFullWait into the
// mount-wide outage, which starts at the first such failure on the mount and
// ends at the next successful upload: after a long outage, queued chunks
// fail with ENOSPC at once until the cluster has room again.
func (wfs *WFS) waitForStorage(now time.Time, chunkFullSince *time.Time) bool {
	if chunkFullSince.IsZero() {
		*chunkFullSince = now
	}
	since := now.UnixNano()
	// A successful upload can end the outage between these two calls.
	if !wfs.storageFullSince.CompareAndSwap(0, since) {
		if s := wfs.storageFullSince.Load(); s != 0 {
			since = s
		}
	}
	wait := wfs.option.StorageFullWait
	return now.Sub(*chunkFullSince) < wait && now.UnixNano()-since < int64(wait)
}

// storageAvailable ends the outage that waitForStorage measures.
func (wfs *WFS) storageAvailable() {
	if wfs.option.StorageFullWait > 0 && wfs.storageFullSince.Load() != 0 {
		wfs.storageFullSince.Store(0)
	}
}

func (pages *ChunkedDirtyPages) Destroy() {
	pages.attachLock.Lock()
	pages.destroyed.Store(true)
	pages.attachLock.Unlock()
	pages.uploadPipeline.Shutdown()
}

func (pages *ChunkedDirtyPages) EvictOneWritableChunk() bool {
	return pages.uploadPipeline.EvictOneWritableChunk()
}

func (pages *ChunkedDirtyPages) ProactiveFlush(nowNs, idleThresholdNs, maxHoldNs, fillRatio int64, frontierLag int, isSequential bool) bool {
	return pages.uploadPipeline.ProactiveFlush(nowNs, idleThresholdNs, maxHoldNs, fillRatio, frontierLag, isSequential)
}

func (pages *ChunkedDirtyPages) LockForRead(startOffset, stopOffset int64) {
	pages.uploadPipeline.LockForRead(startOffset, stopOffset)
}
func (pages *ChunkedDirtyPages) UnlockForRead(startOffset, stopOffset int64) {
	pages.uploadPipeline.UnlockForRead(startOffset, stopOffset)
}
