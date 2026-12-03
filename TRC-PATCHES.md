# TRC patches

`trc` (the default branch) is an upstream release tag plus the patches below. It changes only through pull requests: the organization's base ruleset forbids force-pushes to default branches. `master` mirrors upstream and is never changed by hand. Each patch is also on a `fix/<name>` branch cut from upstream `master`, for its upstream PR.

Base: upstream `4.55`.

| Patch | Branch | Upstream PR | Status | Notes |
|---|---|---|---|---|
| filer: rename a directory that holds a hard link on SQL stores | `fix/hardlink-dir-rename` | [#13001](https://github.com/seaweedfs/seaweedfs/pull/13001) | merged upstream (e13f362); drop on the next upstream release | |
| volume, operation: refresh the write JWT for replica forwards and filer-proxy retries | `fix/replica-jwt-refresh` | [#13028](https://github.com/seaweedfs/seaweedfs/pull/13028) | carried | The volume-server half is load-bearing: a write is fixed only once its primary volume server runs the patch; the mount half alone does not fix it. Strato keeps its 60 s write JWT expiry regardless. Key rotation: a new write signing key must be present as `previous_key` (verify-only) on every volume server before any volume server makes it current, since replicas verify forward JWTs minted with the current key of the primary. |
| filer: cap list snapshots at the peers' delivery watermark | `fix/list-snapshot-peer-watermark` | [#13109](https://github.com/seaweedfs/seaweedfs/pull/13109) | merged upstream (5a92876); drop on the next upstream release | With several filers on one store, a mount could read a just-closed file as empty (size 0) until its next directory listing, up to a minute: a listing snapshot could claim a peer's uncommitted write, and the mount dropped the write's event as already listed. Seen about once per 2M small files with writers sharing a directory (strato-fs `suites/readback.yaml`). |
| mount: fence events below a cached entry's own commit stamp | `fix/entry-commit-fence` | [#13152](https://github.com/seaweedfs/seaweedfs/pull/13152), [#13189](https://github.com/seaweedfs/seaweedfs/pull/13189) | merged upstream (df2fa63, 5815d13); drop on the next upstream release | Completes #13109: with the lower listing snapshot, a delayed older event (an empty create, a partial flush) could roll a listed, newer entry back until the next event arrived. Includes the upstream maintainer's follow-up #13189: an in-place update at exactly a listed entry's commit stamp no longer deletes the entry, and an open handle no longer takes a payload the cache fenced out. |
| mount: fail an unlink or rename the filer did not apply | `fix/unlink-delete-error` | [#13140](https://github.com/seaweedfs/seaweedfs/pull/13140) | merged upstream (3c7b3fc); drop on the next upstream release | An unlink whose delete failed (every filer unreachable, or refused) returned 0 and marked the open handle deleted, so its later writes were dropped while `close()` returned 0 and the file stayed stored (strato-fs `docs/posix.md` B1). It now holds the handle's flushes until the filer answers and marks it only after the delete, so a close during the delete, or a writeback close queued before it, publishes when the delete fails; it returns EIO. A rename over an open file had the same window and now marks the replaced handle only once the rename went through. Includes the upstream maintainer's follow-ups (#15): the async flush reads the mark under the handle lock. |
| shell: tier upload by data center | `fix/tier-upload-datacenter` | pending | carried | `volume.tier.upload -dataCenter=<dc>` selects only that data center's volumes, so each cloud's volume servers tier to their own cloud's backend (strato-fs runs one per cloud in the masters' maintenance). It selects as `volume.tier.move` does, without volumes already tiered: the erasure-coding selection it reused skipped volumes whose servers had under 2 free volume slots, so a full disk kept its volumes local. |
| volume.tier.upload: restore replicas after a failed upload | `fix/tier-upload-restore` | pending | carried | Fixes upstream #13223: a failed freeze or upload restores each replica's prior read-only state; replicas stay read-only only when the remote copy may still be attached. `-dest` is required before any replica is touched. |
| volume.tier.upload: batch-tier full disks, skip failed volumes | `fix/tier-upload-batch` | pending | carried | Batch selection needs no free volume slot (a disk below `-minFreeSpace` is where tiering is needed most); a failed volume is reported and the batch continues. |
| volume: report read-only reasons in VolumeStatus | `feat/volume-readonly-reasons` | pending | carried | VolumeStatus returns `no_write_or_delete`, `no_write_can_delete` and `disk_space_low`; the shell's replica freeze undoes only its own mark instead of unmounting and remounting the volume. |
| volume.tier.upload: `-maxParallelization` | `feat/tier-upload-parallel` | pending | carried | Uploads up to N volumes at once, never two from one volume server; each uploads from an already-tiered replica or the least busy replica server. |
| volume.tier.upload: `-diskUsageAbovePercent` | `feat/tier-upload-disk-usage` | pending | carried | Tiers the oldest quiet volumes of each physical disk at or above the limit until it would drop to 95% of it. |
| heartbeat: report filesystem bytes per physical disk | `feat/heartbeat-disk-bytes` | pending | carried | Per-disk total and free bytes in heartbeats and `DiskInfo`, so a full disk next to an empty one of the same type is visible to per-disk gates. |
| volume: land a tiered volume's index on its replica's full disk | `fix/volume-copy-low-disk` | pending | carried | After tiering, VolumeCopy of the .idx/.vif onto the other replicas may reserve the full disk already holding the replica, so their local .dat is freed. |
| mount: `-storageFullWait` | `mount-storage-full-wait` | pending | carried | Default 0 (unchanged). Keeps a chunk upload retrying while the master has no writable volumes, for up to the wait, instead of failing writes with ENOSPC at once. |
| mount: return ENOENT when rename source is gone | `backport/post-4.55-fixes` | part of [#13064](https://github.com/seaweedfs/seaweedfs/pull/13064) | errno part merged upstream (2e81c0b); drop on the next upstream release | A rename whose source is absent got EIO instead of ENOENT. The rest of #13064 (forwarding the rename to the write owner) needs #12967 and #12904 and does nothing on a shared filer store, so it is not taken. |

When a patch is merged upstream, drop it at the next rebase onto a release that contains it and mark it merged here.

## Upstream backports

Fixes merged upstream after `4.55`, cherry-picked with `git cherry-pick -x` (branch `backport/post-4.55-fixes`), so each commit names its upstream commit. Parts that need upstream features this fork lacks (scoped tokens, NFS export, maintenance mode, the newer entry-transaction code) are left out of the picks. Rust volume server (`seaweed-volume/`) changes are kept where they applied cleanly and left out where they conflicted; this fork neither builds nor ships it. All are dropped at the next rebase onto an upstream release that contains them.

| Fix | Upstream PR | Upstream commit | Notes |
|---|---|---|---|
| mount: delete chunks overwritten before their first publication | [#12910](https://github.com/seaweedfs/seaweedfs/pull/12910) | ae0f1a2 | |
| mount: keep an unpublished create's writes when another mount takes its name | [#12943](https://github.com/seaweedfs/seaweedfs/pull/12943) | da95187 | |
| mount: keep the furthest dirty stop when a read spans chunks | [#12957](https://github.com/seaweedfs/seaweedfs/pull/12957) | ae60559 | Prerequisite of #13215. |
| filer: compare garbage chunks by needle identity | [#12992](https://github.com/seaweedfs/seaweedfs/pull/12992) | 1f8ad70 | Prerequisite of #13051; scope-check part left out. |
| filer: fold only runs of small chunks that lie end to end | [#13041](https://github.com/seaweedfs/seaweedfs/pull/13041) | 50ac729 | |
| filer, mount: read a manifest's chunks only within its span | [#13048](https://github.com/seaweedfs/seaweedfs/pull/13048) | c7fc40c | |
| filer: keep a stored manifest when a commit lists its chunks flat | [#13051](https://github.com/seaweedfs/seaweedfs/pull/13051) | f6b130f | Applied to the fork's older CreateEntry/UpdateEntry by hand; uses `FindEntry` where upstream uses `FindEntryWithoutRemoteFetch`. |
| mount: store a truncate through an open handle before answering | [#13089](https://github.com/seaweedfs/seaweedfs/pull/13089) | 889af96 | Without `-nfsExport`, which the fork lacks: a no-op under `-writebackCache`. |
| filer: end a listing at a short page, and make every store fill its pages | [#13105](https://github.com/seaweedfs/seaweedfs/pull/13105) | 3836311 | |
| master: keep writes available when the replica placement cannot be satisfied | [#13178](https://github.com/seaweedfs/seaweedfs/pull/13178) | aeca7a9 | Opt-in, `master.replication.degraded_growth_min_copies` (default 0, off). |
| filer: clip chunk group reads at EOF | [#13182](https://github.com/seaweedfs/seaweedfs/pull/13182) | 54f0c7c | |
| mount: take the two handle locks of CopyFileRange in one order | [#13197](https://github.com/seaweedfs/seaweedfs/pull/13197) | 265b3aa | |
| mount: fail the flush when dirty pages cannot be read back from the swap file | [#13198](https://github.com/seaweedfs/seaweedfs/pull/13198) | de76148 | |
| volume: keep a low-disk location read-only until free space is back by a margin | [#13199](https://github.com/seaweedfs/seaweedfs/pull/13199) | e9fa580 | 1% of the disk above `-minFreeSpace`. |
| mount: buffer a write in memory when the swap file cannot take it | [#13205](https://github.com/seaweedfs/seaweedfs/pull/13205) | d715c4e | |
| volume: refuse a write the local volume already rejects before forwarding it to the replicas | [#13214](https://github.com/seaweedfs/seaweedfs/pull/13214) | f915793 | |
| mount: fail a read of dirty pages that cannot be read back from the swap file | [#13215](https://github.com/seaweedfs/seaweedfs/pull/13215) | e8fef6b | |
| volume: refuse a batch delete while a replica is offline | [#12311](https://github.com/seaweedfs/seaweedfs/pull/12311) | c8cd1a7 | Rust part left out. |
| vacuum: compact copies held read-only by a readonlyCanDelete mark | [#13283](https://github.com/seaweedfs/seaweedfs/pull/13283) | 6a67fe5 | |

Not taken: #13064 beyond its errno part (above), and #13281 (scoped-token commits only).

## Releases

Tags are `<upstream version>-trc.<n>`, for example `4.55-trc.1`. Pushing one runs `.github/workflows/trc-release.yml`, which builds `weed` as the large-disk Linux amd64 releases from upstream do and publishes, each with its `.sha256`:

| Asset | Build tags | Use |
| --- | --- | --- |
| `linux_amd64_large_disk.tar.gz` | `5BytesOffset` | mounts |
| `linux_amd64_full_large_disk.tar.gz` | `5BytesOffset,elastic,gocdk,rclone,sqlite,tarantool,tikv,ydb` | servers: only this build carries the rclone tier backend |

Each archive holds the `weed` binary at its root, like the upstream archives. The build sets `version.COMMIT` to the tag, so `weed version` prints it, for example `version 8000GB 4.55 4.55-trc.1 linux amd64`.

## Moving to a new upstream release

`.github/workflows/trc-upstream-sync.yml` fast-forwards `master` weekly and opens an issue when upstream publishes a release whose tag is not in this repo yet. Then:

1. `git fetch upstream tag <ver>` and `git push origin <ver>`.
2. On a branch from `trc`, `git merge <ver>`; for each patch upstream merged, keep upstream's version in conflicts, and update the base and table above.
3. Open a pull request into `trc`, merge it, and tag the merge commit `<ver>-trc.1`.
