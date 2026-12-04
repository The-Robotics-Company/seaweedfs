package mount

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// posixSessionFile, in the mount's cache directory, names the routed-lock
// session of the process serving the mount. A clean unmount removes the
// directory; a mount process that was killed leaves the file behind.
const posixSessionFile = "posix-lock-session"

// posixPredecessorWait is how long routed lock calls wait after a mount
// process finds that its predecessor on this mount point died without
// unmounting. The predecessor's locks stay on the owner filers until they reap
// its session: at most the filer's session TTL (15s) after its last keepalive,
// plus the filer's sweep interval (5s). Its last keepalive was before this
// process started, so waiting this long from the start covers it. A variable
// so tests can shorten it.
var posixPredecessorWait = 21 * time.Second

// startPosixSession records this process's lock session in the mount's cache
// directory. When the file there names another session, the previous process
// serving this mount point died without unmounting, and the filers still
// report the locks its applications held: lock calls wait until the filers
// reaped them. Otherwise a process starting after the crash finds the dead
// processes' locks, and takes them for live ones. SQLite, for one, then trusts
// the stale WAL index in the -shm file instead of rebuilding it from the WAL,
// reads an old snapshot, and writes over committed transactions; in rollback
// journal mode it leaves a hot journal unrolled.
func (wfs *WFS) startPosixSession(dir string) {
	if dir == "" {
		return
	}
	file := filepath.Join(dir, posixSessionFile)
	own := strconv.FormatUint(wfs.posixSid, 16)
	if prev, err := os.ReadFile(file); err == nil && strings.TrimSpace(string(prev)) != own {
		wfs.posixLocksReadyAt.Store(time.Now().Add(posixPredecessorWait).UnixNano())
		glog.Warningf("mount restarted after its previous process (lock session %s) died: lock calls wait %v until the filers dropped its locks", strings.TrimSpace(string(prev)), posixPredecessorWait)
	}
	tmp := file + ".tmp"
	if err := os.WriteFile(tmp, []byte(own+"\n"), 0o644); err != nil {
		glog.Warningf("record lock session in %s: %v", file, err)
		return
	}
	if err := os.Rename(tmp, file); err != nil {
		glog.Warningf("record lock session in %s: %v", file, err)
	}
}

// waitPosixPredecessor holds a routed lock call until the locks of a dead
// predecessor process are gone, see startPosixSession.
func (wfs *WFS) waitPosixPredecessor(cancel <-chan struct{}) fuse.Status {
	wait := time.Until(time.Unix(0, wfs.posixLocksReadyAt.Load()))
	if wait <= 0 {
		return fuse.OK
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-cancel:
		return fuse.EINTR
	case <-timer.C:
		return fuse.OK
	}
}
