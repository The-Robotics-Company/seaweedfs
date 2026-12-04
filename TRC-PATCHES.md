# TRC patches

`trc` (the default branch) is an upstream commit plus the patches below. It changes only through pull requests: the organization's base ruleset forbids force-pushes to default branches. `master` mirrors upstream and is never changed by hand. Each patch is also on a `fix/<name>` branch cut from upstream `master`, for its upstream PR.

Base: upstream `master` at [`d9eaf85cd`](https://github.com/seaweedfs/seaweedfs/commit/d9eaf85cd) (2026-12-03), version 4.56 plus 217 unreleased first-parent commits (`git describe`: `4.56-5246-gd9eaf85cd`, most of the count being the seaweed-block history imported by #13358). Every fix merged upstream up to that commit is in the base, the former post-4.55 backports among them.

| Patch | Branch | Upstream PR | Status | Notes |
|---|---|---|---|---|
| shell: tier upload by data center | `fix/tier-upload-datacenter` | pending | carried | `volume.tier.upload -dataCenter=<dc>` selects only that data center's volumes, so each cloud's volume servers tier to their own cloud's backend (strato-fs runs one per cloud in the masters' maintenance). It selects as `volume.tier.move` does, without volumes already tiered: the erasure-coding selection upstream uses skips volumes whose servers have under 2 free volume slots, so a full disk kept its volumes local. An empty `-disk` now selects every disk type, as upstream #13254 made it (on 4.55 it meant hdd only). |
| volume.tier.upload: restore replicas after a failed upload | `fix/tier-upload-restore` | pending | carried, ported | Upstream #13254 fixed #13223 its own way: it skips replicas the topology lists as read-only and reopens the others. The port keeps #13254's destination check, its thaw of the not yet copied replicas when the metadata copy fails and its delete re-enable on the source, and restores each replica's exact prior state from VolumeStatus instead: a replica read-only only for low disk space, the usual case when tiering, would otherwise keep the freeze until its volume server restarts. Replicas also stay frozen when the stream broke (Unavailable, Canceled, DeadlineExceeded) and the source may still attach the remote copy. |
| volume.tier.upload: batch-tier full disks, skip failed volumes | `fix/tier-upload-batch` | pending | carried, test only | Upstream #13254 already keeps going past a failed volume, and the selection without a free volume slot is in the data-center patch; only the test remains. |
| volume: report read-only reasons in VolumeStatus | `feat/volume-readonly-reasons` | pending | carried | VolumeStatus returns `no_write_or_delete`, `no_write_can_delete` and `disk_space_low`; the shell's replica freeze undoes only its own mark instead of unmounting and remounting the volume. |
| volume.tier.upload: `-maxParallelization` | `feat/tier-upload-parallel` | pending | carried | Uploads up to N volumes at once, never two from one volume server; each uploads from an already-tiered replica or the least busy replica server. Failures come back joined per volume, as #13254 reports them. |
| volume.tier.upload: `-diskUsageAbovePercent` | `feat/tier-upload-disk-usage` | pending | carried | Tiers the oldest quiet volumes of each physical disk at or above the limit until it would drop to 95% of it. |
| heartbeat: report filesystem bytes per physical disk | `feat/heartbeat-disk-bytes` | pending | carried | Per-disk total and free bytes in heartbeats and `DiskInfo`, so a full disk next to an empty one of the same type is visible to per-disk gates. `master.pb.go` regenerated with protoc 35.0 and protoc-gen-go v1.36.6, as upstream's. |
| volume: land a tiered volume's index on its replica's full disk | `fix/volume-copy-low-disk` | pending | carried | After tiering, VolumeCopy of the .idx/.vif onto the other replicas may reserve the full disk already holding the replica, so their local .dat is freed. |
| mount: `-storageFullWait` | `mount-storage-full-wait` | pending | carried | Default 0 (unchanged). Keeps a chunk upload retrying while the master has no writable volumes, for up to the wait, instead of failing writes with ENOSPC at once. |
| mount: take a handle's distributed lock once for concurrent write opens | `fix/lock` | pending | carried | With `-dlm`, a second write open of a file attaching to its handle while the first was still acquiring the handle's DLM lock asked for the lock again under the same mount owner; the lock is not reentrant, so the open waited forever on its own mount's lock (qual-repro-lock: a fcntl counter stuck in `open` on every client). Acquisition is now serialized per handle and reused. |
| mount: let an interrupt end a write open's wait for the distributed lock | `fix/lock` | pending | carried | A write open waiting for another mount's DLM lock, or for its handle's acquisition, returns EINTR on the FUSE interrupt instead of staying in D state. Adds `LockClient.NewBlockingLongLivedLockContext`. |
| mount: order lock calls against the keepalive re-assertion | `fix/lock` | pending | carried | The keepalive re-asserts a key's locks from a mirror snapshot, and the owner filer replaces the session's locks on the key with it. A lock call on the key between the snapshot and its arrival was undone: with two processes of one mount alternating a flock, the second's grant was dropped and the first's stale lock reinstated, so both held it (qual-repro-lock rc2: flock counter 1997 of 2000; the 4.55 stress-ng double LOCK_EX). Lock calls now hold their key's stripe shared, the re-assertion exclusively. |
| mount: hold lock calls until a killed predecessor's locks are reaped | `fix/sqlite-wal` | pending | carried | With `-dlm`, a mount restarted after a SIGKILL reported the dead process's POSIX locks (on the filer until its 15 s lease is reaped) as live. SQLite in WAL mode then skipped recovery, trusted the stale `-shm` WAL index and lost acknowledged commits (qual-repro-sqlite). The mount records its lock session in its cache directory, and after an unclean restart routed lock calls wait 21 s. |
| filer: reap a POSIX lock session that dies before its first keepalive | `fix/sqlite-wal` | pending | carried | An unscoped session was leased only from its first keepalive, so a mount killed within 5 s of its first lock held that lock until the filer restarted. The lease now starts at its first grant. |
| filer, mount: grant a POSIX lock downgrade during warm-up and cooling | `fix/posix-cooling` | pending | carried | A fresh lock-owner filer (restart warm-up, or the 5 s after the prior owner died) deferred every TRY_LOCK as EAGAIN, so SQLite's EXCLUSIVE-to-SHARED downgrade after a commit failed with SQLITE_IOERR_RDLOCK ("disk I/O error") whenever the filer holding a database's lock was killed. A request its owner's held locks cover (by the owner's table, or by the holdings the mount now sends with TRY_LOCK) is granted at once; upgrades, widenings and known conflicts still wait. UNLOCK was never deferred. |
| operation: re-assign at once on a replica shortfall | `fix/posix-cooling` | pending | carried | A chunk upload refused with "writable replication locations [N] is less than volume V replication copy count [M]" (a replica server just died) no longer retries the same file id 3 times and waits out the 1 s backoff: it re-assigns at once, up to 3 times, before the regular retry takes over. The master drops the volume from the writable list within milliseconds of the server's death, so the next assignment lands on a healthy volume. Saved ~2 s per affected chunk in qual-repro-sqlite; it was never an EIO. |
| mount: lower a hard link's count when one of its names goes, and for a name a listing missed; fence a hard-linked name by its own commit stamp | `fix/nlink` | pending | carried | A peer's unlink, or a rename over a hard-linked name, left the file's other cached names with the count from before on every other mount, for good (strato-fs qual storm: "6 links, want 4"), and on the renaming mount where the replaced name was not cached. Delete events now lower the cached count, gated by the group's version floor and the name's tombstone; a directory listing sets the counts of the hard-linked files it holds; a rename over a hard-linked name refreshes its other names from the filer, as unlink does. A hard-linked name is fenced by its own commit stamp, not its file's last one: a peer's delete delivered after a later link of the file left the name cached (qual storm on rc2: "unexpected"). |
| mount: accept a create its lost reply already stored | `fix/create-filer-kill` | pending | carried | A filer killed after storing a create but before replying made the mount's retry on the next filer fail on its own entry: fsync EIO on a complete file, or O_EXCL open EEXIST leaving an empty file (strato-fs qual create under filer kills). After an unanswered attempt, a refused create looks the entry up and succeeds when it is exactly the one sent (inode, nanosecond times, mode, owner, size, chunk ids). |
| mount: stamp dirty pages in the order they land | `fix/fsx-copy-range` | pending | carried | Overlapping chunk uploads resolve by timestamp, but a sealed 2 MiB chunk carried older unflushed bytes stamped with its newest time, and CopyFileRange pieces shared one timestamp while Write took its timestamp before the handle lock; a later write could lose to older bytes (fsx READ BAD DATA on 16 MiB files). SaveDataAt now forces increasing timestamps in apply order. |

Dropped at the rebase onto upstream `master`, as the base has them:

| Patch | Upstream PR | Upstream commit | Upstream release |
|---|---|---|---|
| filer: rename a directory that holds a hard link on SQL stores (both fork commits) | [#13001](https://github.com/seaweedfs/seaweedfs/pull/13001) | e13f362 | 4.56 |
| volume, operation: refresh the write JWT for replica forwards and filer-proxy retries | [#13028](https://github.com/seaweedfs/seaweedfs/pull/13028) | a409877 | 4.56 |
| filer: cap list snapshots at the peers' delivery watermark | [#13109](https://github.com/seaweedfs/seaweedfs/pull/13109) | 5a92876 | 4.56 |
| mount: fence events below a cached entry's own commit stamp, and its follow-up keeping in-place updates at a listed entry's commit stamp | [#13152](https://github.com/seaweedfs/seaweedfs/pull/13152), [#13189](https://github.com/seaweedfs/seaweedfs/pull/13189) | df2fa63, 5815d13 | unreleased |
| mount: fail an unlink or rename the filer did not apply, with the maintainer's follow-ups (unlink mark read under the handle lock, FreeBSD test helper) | [#13140](https://github.com/seaweedfs/seaweedfs/pull/13140) | 3c7b3fc | unreleased |
| mount: return ENOENT when rename source is gone (`backport/post-4.55-fixes`) | errno part of [#13064](https://github.com/seaweedfs/seaweedfs/pull/13064) | 2e81c0b | 4.56 |
| docs(trc) table fixes | | | superseded by this file |

The write JWT notes still hold with #13028 upstream: a write is fixed only once its primary volume server runs it, and a new write signing key must be present as `previous_key` (verify-only) on every volume server before any volume server makes it current, since replicas verify forward JWTs minted with the current key of the primary.

When a patch is merged upstream, drop it at the next rebase onto an upstream commit that contains it and list it as dropped here.

## Upstream backports

None: the post-4.55 backports (`backport/post-4.55-fixes`, `4.55-trc.12-rc1`: #12910, #12943, #12957, #12992, #13041, #13048, #13051, #13089, #13105, #13178, #13182, #13197, #13198, #13199, #13205, #13214, #13215, #12311, #13283) are in the base, in full, including the parts the backports left out (#13064's forwarding, #13281's scoped-token commits, the `-nfsExport` half of #13089).

## Releases

Tags are `<upstream version>-trc.<n>`, for example `4.56-trc.1`. Pushing one runs `.github/workflows/trc-release.yml`, which builds `weed` as the large-disk Linux amd64 releases from upstream do and publishes, each with its `.sha256`:

| Asset | Build tags | Use |
| --- | --- | --- |
| `linux_amd64_large_disk.tar.gz` | `5BytesOffset` | mounts |
| `linux_amd64_full_large_disk.tar.gz` | `5BytesOffset,elastic,gocdk,rclone,sqlite,tarantool,tikv,ydb` | servers: only this build carries the rclone tier backend |

Each archive holds the `weed` binary at its root, like the upstream archives. The build sets `version.COMMIT` to the tag, so `weed version` prints it, for example `version 8000GB 4.56 4.56-trc.1 linux amd64`.

## Moving to a new upstream base

`.github/workflows/trc-upstream-sync.yml` fast-forwards `master` weekly and opens an issue when upstream publishes a release whose tag is not in this repo yet. Then:

1. `git fetch upstream` and, for a release, `git fetch upstream tag <ver>` and `git push origin <ver>`.
2. On a branch from the new base, `git cherry-pick -x` each carried patch in order, dropping those upstream merged; where upstream reworked the code a patch touches, port the patch's intent onto it. Update the base and the tables above.
3. Open a pull request into `trc`, merge it, and tag the merge commit `<ver>-trc.1`.
