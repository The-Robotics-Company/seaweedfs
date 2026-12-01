# TRC patches

`trc` (the default branch) is an upstream release tag plus the patches below. It changes only through pull requests: the organization's base ruleset forbids force-pushes to default branches. `master` mirrors upstream and is never changed by hand. Each patch is also on a `fix/<name>` branch cut from upstream `master`, for its upstream PR.

Base: upstream `4.55`.

| Patch | Branch | Upstream PR | Status | Notes |
|---|---|---|---|---|
| filer: rename a directory that holds a hard link on SQL stores | `fix/hardlink-dir-rename` | [#13001](https://github.com/seaweedfs/seaweedfs/pull/13001) | merged upstream (e13f362); drop on the next upstream release |
| volume, operation: refresh the write JWT for replica forwards and filer-proxy retries | `fix/replica-jwt-refresh` | [#13028](https://github.com/seaweedfs/seaweedfs/pull/13028) | carried | The volume-server half is load-bearing: a write is fixed only once its primary volume server runs the patch; the mount half alone does not fix it. Strato keeps its 60 s write JWT expiry regardless. Key rotation: a new write signing key must be present as `previous_key` (verify-only) on every volume server before any volume server makes it current, since replicas verify forward JWTs minted with the current key of the primary. |
| filer: cap list snapshots at the peers' delivery watermark | `fix/list-snapshot-peer-watermark` | [#13109](https://github.com/seaweedfs/seaweedfs/pull/13109) | merged upstream (5a92876); drop on the next upstream release | With several filers on one store, a mount could read a just-closed file as empty (size 0) until its next directory listing, up to a minute: a listing snapshot could claim a peer's uncommitted write, and the mount dropped the write's event as already listed. Seen about once per 2M small files with writers sharing a directory (strato-fs `suites/readback.yaml`). |
| mount: fence events below a cached entry's own commit stamp | `fix/entry-commit-fence` | [#13152](https://github.com/seaweedfs/seaweedfs/pull/13152), [#13189](https://github.com/seaweedfs/seaweedfs/pull/13189) | merged upstream (df2fa63, 5815d13); drop on the next upstream release | Completes #13109: with the lower listing snapshot, a delayed older event (an empty create, a partial flush) could roll a listed, newer entry back until the next event arrived. Includes the upstream maintainer's follow-up #13189: an in-place update at exactly a listed entry's commit stamp no longer deletes the entry, and an open handle no longer takes a payload the cache fenced out. |
| mount: fail an unlink or rename the filer did not apply | `fix/unlink-delete-error` | [#13140](https://github.com/seaweedfs/seaweedfs/pull/13140) | merged upstream (3c7b3fc); drop on the next upstream release | An unlink whose delete failed (every filer unreachable, or refused) returned 0 and marked the open handle deleted, so its later writes were dropped while `close()` returned 0 and the file stayed stored (strato-fs `docs/posix.md` B1). It now holds the handle's flushes until the filer answers and marks it only after the delete, so a close during the delete, or a writeback close queued before it, publishes when the delete fails; it returns EIO. A rename over an open file had the same window and now marks the replaced handle only once the rename went through. Includes the upstream maintainer's follow-ups (#15): the async flush reads the mark under the handle lock. |
| shell: tier upload by data center | `fix/tier-upload-datacenter` | pending | carried | `volume.tier.upload -dataCenter=<dc>` selects only that data center's volumes, so each cloud's volume servers tier to their own cloud's backend (strato-fs runs one per cloud in the masters' maintenance). It selects as `volume.tier.move` does, without volumes already tiered: the erasure-coding selection it reused skipped volumes whose servers had under 2 free volume slots, so a full disk kept its volumes local. |

When a patch is merged upstream, drop it at the next rebase onto a release that contains it and mark it merged here.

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
