package shell

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/topology/balancer"

	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// maxTierConcurrency caps per-request multipart transfer concurrency.
const maxTierConcurrency = 1024

// validateTierConcurrency rejects values that would wrap when narrowed to the
// int32 proto field or exhaust volume-server resources. 0 means backend default.
func validateTierConcurrency(n int) error {
	if n < 0 || n > math.MaxInt32 {
		return fmt.Errorf("concurrency must be between 0 and %d, got %d", math.MaxInt32, n)
	}
	if n > maxTierConcurrency {
		return fmt.Errorf("concurrency must be at most %d, got %d", maxTierConcurrency, n)
	}
	return nil
}

func init() {
	Commands = append(Commands, &commandVolumeTierUpload{})
}

type commandVolumeTierUpload struct {
}

func (c *commandVolumeTierUpload) Name() string {
	return "volume.tier.upload"
}

func (c *commandVolumeTierUpload) Help() string {
	return `upload the dat file of a volume to a remote tier

	volume.tier.upload [-collection=""] [-dataCenter=<dc>] [-fullPercent=95] [-quietFor=1h] [-maxParallelization=1] -dest=<storage_backend>
	volume.tier.upload [-collection=""] [-dataCenter=<dc>] -diskUsageAbovePercent=<percent> [-quietFor=1h] [-maxParallelization=1] -dest=<storage_backend>
	volume.tier.upload [-collection=""] -volumeId=<volume_id> -dest=<storage_backend> [-keepLocalDatFile] [-concurrency=<n>]

	e.g.:
	volume.tier.upload -volumeId=7 -dest=s3
	volume.tier.upload -volumeId=7 -dest=s3.default
	volume.tier.upload -volumeId=7 -dest=s3.telegram -concurrency=1

	The <storage_backend> is defined in master.toml.
	For example, "s3.default" in [storage.backend.s3.default]

	This command will move the dat file of a volume to a remote tier.

	SeaweedFS enables scalable and fast local access to lots of files, 
	and the cloud storage is slower by cost efficient. How to combine them together?

	Usually the data follows 80/20 rule: only 20% of data is frequently accessed.
	We can offload the old volumes to the cloud.

	With this, SeaweedFS can be both fast and scalable, and infinite storage space.
	Just add more local SeaweedFS volume servers to increase the throughput.

	The index file is still local, and the same O(1) disk read is applied to the remote file.

	Batch mode uploads up to -maxParallelization volumes at a time, never two
	from the same volume server, whose network bounds its uploads.

	With -diskUsageAbovePercent, batch mode tiers the oldest quiet volumes of
	each physical disk used at or above that percentage, the disk with the most
	bytes over the limit first, until its usage would drop to 95% of the limit,
	whatever their size, so -fullPercent does not apply.

	Each replica keeps its own local index pointing at the same remote object,
	so the volume keeps its replica count for reads after tiering.

`
}

func (c *commandVolumeTierUpload) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeTierUpload) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	tierCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	volumeId := tierCommand.Int("volumeId", 0, "the volume id")
	collection := tierCommand.String("collection", "", "comma-separated collection names, wildcards, or regex patterns; empty matches the collection with no name")
	dataCenter := tierCommand.String("dataCenter", "", "only volumes in this data center, e.g. to send each data center's volumes to its own backend")
	fullPercentage := tierCommand.Float64("fullPercent", 95, "the volume reaches the percentage of max volume size")
	quietPeriod := tierCommand.Duration("quietFor", 24*time.Hour, "select volumes without no writes for this period")
	dest := tierCommand.String("dest", "", "the target tier name")
	keepLocalDatFile := tierCommand.Bool("keepLocalDatFile", false, "whether keep local dat file")
	disk := tierCommand.String("disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	concurrency := tierCommand.Int("concurrency", 0, "multipart upload concurrency (0 = backend default)")
	maxParallelization := tierCommand.Int("maxParallelization", 1, "upload up to X volumes at a time, at most one per volume server")
	diskUsageAbovePercent := tierCommand.Int("diskUsageAbovePercent", 0, "tier the oldest volumes of each physical disk used at or above this percentage; 0 disables")
	if err = tierCommand.Parse(args); err != nil {
		return err
	}

	if err = validateTierConcurrency(*concurrency); err != nil {
		return err
	}
	if *dest == "" {
		return fmt.Errorf("-dest is required")
	}
	if *maxParallelization < 1 {
		return fmt.Errorf("-maxParallelization must be at least 1, got %d", *maxParallelization)
	}
	if *diskUsageAbovePercent < 0 || *diskUsageAbovePercent >= 100 {
		return fmt.Errorf("-diskUsageAbovePercent must be between 0 and 99, got %d", *diskUsageAbovePercent)
	}
	setFlags := make(map[string]bool)
	tierCommand.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })
	if *volumeId != 0 && (setFlags["diskUsageAbovePercent"] || setFlags["maxParallelization"]) {
		return fmt.Errorf("-diskUsageAbovePercent and -maxParallelization apply to batch mode, not to -volumeId")
	}
	if *diskUsageAbovePercent > 0 {
		if *keepLocalDatFile {
			return fmt.Errorf("-keepLocalDatFile frees no disk space, so it cannot be combined with -diskUsageAbovePercent")
		}
		if setFlags["fullPercent"] {
			return fmt.Errorf("-fullPercent does not apply with -diskUsageAbovePercent")
		}
	}

	if err = commandEnv.confirmIsLocked(args); err != nil {
		return
	}

	vid := needle.VolumeId(*volumeId)

	// volumeId is provided
	if vid != 0 {
		return doVolumeTierUpload(commandEnv, writer, *collection, vid, "", *dest, *keepLocalDatFile, *concurrency)
	}

	topologyInfo, volumeSizeLimitMb, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return err
	}
	fullPercent := *fullPercentage
	if *diskUsageAbovePercent > 0 {
		// a full disk may hold volumes far from the size limit
		fullPercent = 0
	}
	volumeIds, err := collectVolumeIdsForTierUpload(topologyInfo, volumeSizeLimitMb, types.ToDiskType(*disk), *dataCenter, *collection, fullPercent, *quietPeriod)
	if err != nil {
		return err
	}
	if *diskUsageAbovePercent > 0 {
		volumeIds = selectVolumesForDiskUsage(topologyInfo, volumeIds, *diskUsageAbovePercent)
	}
	slices.Sort(volumeIds)
	fmt.Printf("tier upload volumes: %v\n", volumeIds)

	var sources map[needle.VolumeId]string
	if *maxParallelization > 1 {
		sources = pickTierUploadSources(topologyInfo, volumeIds, *dataCenter)
	}
	// One task group per source server uploads its volumes one at a time, so
	// no server's network carries two uploads. A serial run is one group.
	var groups [][]ErrorWaitGroupTask
	groupOf := make(map[string]int)
	writer = &lockedWriter{w: writer}
	var failed atomic.Int32
	for _, vid := range volumeIds {
		source := sources[vid]
		i, found := groupOf[source]
		if !found {
			i = len(groups)
			groupOf[source] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], func() error {
			// keep going: one failed volume must not block the rest
			if err := doVolumeTierUpload(commandEnv, writer, *collection, vid, source, *dest, *keepLocalDatFile, *concurrency); err != nil {
				fmt.Fprintf(writer, "tier upload volume %d: %v\n", vid, err)
				failed.Add(1)
			}
			return nil
		})
	}
	_ = executeParallelTaskGroups(*maxParallelization, groups)
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("tier upload failed for %d of %d volumes", n, len(volumeIds))
	}
	return nil
}

// collectVolumeIdsForTierUpload selects volumes as volume.tier.move does, leaving out those already in a remote tier. Unlike erasure coding, tiering needs no free volume slot, so a full disk does not keep its volumes local.
func collectVolumeIdsForTierUpload(topologyInfo *master_pb.TopologyInfo, volumeSizeLimitMb uint64, diskType types.DiskType, dataCenter string, collectionPattern string, fullPercentage float64, quietPeriod time.Duration) ([]needle.VolumeId, error) {
	vids, err := collectVolumeIdsForTierChange(topologyInfo, volumeSizeLimitMb, diskType, dataCenter, collectionPattern, fullPercentage, quietPeriod)
	if err != nil {
		return nil, err
	}
	remote := make(map[needle.VolumeId]bool)
	eachDataNode(topologyInfo, func(_ DataCenterId, _ RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, v := range diskInfo.VolumeInfos {
				if v.RemoteStorageName != "" {
					remote[needle.VolumeId(v.Id)] = true
				}
			}
		}
	})
	return slices.DeleteFunc(vids, func(vid needle.VolumeId) bool { return remote[vid] }), nil
}

// pickTierUploadSources picks each volume's upload source as doVolumeTierUpload
// would, an already-tiered replica first; otherwise it spreads the uploads,
// each volume in order going to its replica server with the fewest uploads so
// far, the lowest id on a tie. With dataCenter set, only that data center's
// replicas are sources, so the upload stays in its own cloud.
func pickTierUploadSources(topoInfo *master_pb.TopologyInfo, volumeIds []needle.VolumeId, dataCenter string) map[needle.VolumeId]string {
	replicas := make(map[needle.VolumeId][]string)
	tiered := make(map[needle.VolumeId]string)
	eachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if dataCenter != "" && string(dc) != dataCenter {
			return
		}
		for _, disk := range dn.DiskInfos {
			for _, v := range disk.VolumeInfos {
				vid := needle.VolumeId(v.Id)
				replicas[vid] = append(replicas[vid], dn.Id)
				if t := tiered[vid]; v.RemoteStorageName != "" && (t == "" || dn.Id < t) {
					tiered[vid] = dn.Id
				}
			}
		}
	})
	uploads := make(map[string]int)
	sources := make(map[needle.VolumeId]string)
	for _, vid := range volumeIds {
		source := tiered[vid]
		if source == "" && len(replicas[vid]) > 0 {
			source = slices.MinFunc(replicas[vid], func(a, b string) int {
				return cmp.Or(cmp.Compare(uploads[a], uploads[b]), strings.Compare(a, b))
			})
		}
		if source != "" {
			uploads[source]++
			sources[vid] = source
		}
	}
	return sources
}

// selectVolumesForDiskUsage picks, among candidates, the oldest volumes of each
// physical disk used at or above maxUsagePercent, the disk with the most bytes
// over the limit first, until balancer.BytesOverUsage is met. Tiering a volume
// frees each of its local replicas, so a pick counts toward every disk holding
// one. A volume holding only its super block frees nothing and is skipped.
func selectVolumesForDiskUsage(topoInfo *master_pb.TopologyInfo, candidates []needle.VolumeId, maxUsagePercent int) []needle.VolumeId {
	type physicalDisk struct {
		node    string
		id      uint32
		toFree  int64
		volumes []*master_pb.VolumeInformationMessage
	}
	var disks []*physicalDisk
	holders := make(map[uint32][]*physicalDisk)
	eachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, diskInfo := range dn.DiskInfos {
			for _, pd := range diskInfo.SplitByPhysicalDisk() {
				d := &physicalDisk{node: dn.Id, id: pd.DiskId, volumes: pd.VolumeInfos,
					toFree: balancer.BytesOverUsage(pd.DiskTotalBytes, pd.DiskFreeBytes, maxUsagePercent)}
				disks = append(disks, d)
				for _, v := range pd.VolumeInfos {
					if v.RemoteStorageName == "" {
						holders[v.Id] = append(holders[v.Id], d)
					}
				}
			}
		}
	})
	slices.SortFunc(disks, func(a, b *physicalDisk) int {
		return cmp.Or(cmp.Compare(b.toFree, a.toFree), strings.Compare(a.node, b.node), cmp.Compare(a.id, b.id))
	})
	candidate := make(map[uint32]bool)
	for _, vid := range candidates {
		candidate[uint32(vid)] = true
	}
	var selected []needle.VolumeId
	for _, d := range disks {
		oldestFirst := slices.SortedFunc(slices.Values(d.volumes), func(a, b *master_pb.VolumeInformationMessage) int {
			return cmp.Or(cmp.Compare(a.ModifiedAtSecond, b.ModifiedAtSecond), cmp.Compare(a.Id, b.Id))
		})
		for _, v := range oldestFirst {
			if d.toFree <= 0 {
				break
			}
			if v.RemoteStorageName != "" || !candidate[v.Id] || v.Size <= super_block.SuperBlockSize {
				continue
			}
			candidate[v.Id] = false
			selected = append(selected, needle.VolumeId(v.Id))
			for _, holder := range holders[v.Id] {
				holder.toFree -= int64(v.Size)
			}
		}
	}
	return selected
}

// doVolumeTierUpload uploads the volume from preferredSource, or from any
// replica when it is empty. An already-tiered replica always goes first.
func doVolumeTierUpload(commandEnv *CommandEnv, writer io.Writer, collectionPattern string, vid needle.VolumeId, preferredSource string, dest string, keepLocalDatFile bool, concurrency int) (err error) {
	// find volume location
	topoInfo, _, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return fmt.Errorf("collect topology info: %v", err)
	}

	// The volume server verifies the request's collection against the volume's
	// own, so the pattern must resolve to the actual collection here.
	collection, found, err := findVolumeCollection(topoInfo, vid, collectionPattern)
	if err != nil {
		return err
	}
	if !found {
		if collectionPattern == "" {
			return fmt.Errorf("volume %d not found", vid)
		}
		return fmt.Errorf("volume %d not found in collections matching %s", vid, collectionPattern)
	}

	existingLocations := collectVolumeTierUploadLocations(topoInfo, vid, collection, writer)

	if len(existingLocations) == 0 {
		return fmt.Errorf("volume %d has no replicas in collection %s", vid, collection)
	}

	// Ask every replica for its remote files before freezing any, as the
	// topology can lag behind a recent tiering. A tiered replica goes first.
	holders, err := readRemoteObjectHolders(context.Background(), commandEnv.option.GrpcDialOption, vid, existingLocations)
	if err != nil {
		return fmt.Errorf("read volume %d status: %v", vid, err)
	}
	// a preferred source that no longer holds the volume leaves the first replica
	if i := slices.IndexFunc(existingLocations, func(l wdclient.Location) bool { return l.Url == preferredSource }); i > 0 {
		existingLocations[0], existingLocations[i] = existingLocations[i], existingLocations[0]
	}
	isTiered := func(location wdclient.Location) bool { return len(holders.files[location.ServerAddress()]) > 0 }
	if i := slices.IndexFunc(existingLocations, isTiered); i > 0 {
		existingLocations[0], existingLocations[i] = existingLocations[i], existingLocations[0]
	}
	source := existingLocations[0]

	// Freeze every replica, so none takes a write or delete the others miss
	// while the .dat moves. A failure thaws them, unless the source reads, or
	// may yet read, the remote copy: then they stay frozen until a rerun
	// re-copies the metadata below.
	var restores []func() error
	thaw := func(err error) error {
		for _, restore := range restores {
			err = errors.Join(err, restore())
		}
		return err
	}
	keepFrozen := func(err error, next string) error {
		if len(restores) == 0 {
			return err
		}
		return errors.Join(err, fmt.Errorf("volume %d replicas are left read-only, a mark their volume servers drop on restart; %s", vid, next))
	}
	const rerun = "rerun to finish"
	for _, location := range existingLocations {
		restore, freezeErr := freezeVolumeReplica(commandEnv.option.GrpcDialOption, vid, location.ServerAddress())
		if restore != nil {
			restores = append(restores, restore)
		}
		if freezeErr != nil {
			err = fmt.Errorf("mark volume %d readonly on %s: %v", vid, location.Url, freezeErr)
			if isTiered(source) {
				return keepFrozen(err, rerun)
			}
			return thaw(err)
		}
	}

	// copy the .dat file to remote tier
	err = uploadDatToRemoteTier(commandEnv.option.GrpcDialOption, writer, vid, collection, source.ServerAddress(), dest, keepLocalDatFile, concurrency)
	if err != nil {
		code, alreadyExists := status.Code(err), strings.Contains(err.Error(), fmt.Sprintf("destination %s already exists", dest))
		err = fmt.Errorf("copy dat file for volume %d on %s to %s: %v", vid, source.Url, dest, err)
		switch {
		case code == codes.Unavailable || code == codes.Canceled || code == codes.DeadlineExceeded:
			// the stream broke, not the copy: the server may still attach the remote copy
			return keepFrozen(err, rerun)
		case alreadyExists:
			// the .vif names the remote copy, but the volume still reads its local .dat
			return keepFrozen(err, fmt.Sprintf("remount volume %d on %s with volume.unmount and volume.mount, then rerun", vid, source.Url))
		}
		after, statusErr := readRemoteObjectHolders(context.Background(), commandEnv.option.GrpcDialOption, vid, existingLocations[:1])
		if statusErr != nil {
			return keepFrozen(errors.Join(err, fmt.Errorf("read volume %d status on %s: %v", vid, source.Url, statusErr)), rerun)
		}
		if len(after.files[source.ServerAddress()]) > 0 {
			return keepFrozen(err, rerun)
		}
		return thaw(err)
	}

	if keepLocalDatFile {
		return nil
	}
	// Re-copy the uploaded replica's .idx/.vif onto the other replicas instead
	// of deleting them: the remote object key lives only in the .vif, so losing
	// the single server holding it would orphan the volume.
	for i, location := range existingLocations {
		if i == 0 {
			continue
		}
		fmt.Fprintf(writer, "replicate remote volume %d metadata from %s to %s\n", vid, existingLocations[0].Url, location.Url)
		err = replicateVolumeToServer(context.Background(), commandEnv.option.GrpcDialOption, writer, vid, existingLocations[0].ServerAddress(), location.ServerAddress(), "", 0)
		if err != nil {
			return fmt.Errorf("replicate volume %d from %s to %s: %v", vid, existingLocations[0].Url, location.Url, err)
		}
	}

	return nil
}

// collectVolumeTierUploadLocations lists the replica locations of a volume,
// putting an already-tiered replica first so a rerun after a partial failure
// reuses its remote object instead of uploading a second copy.
func collectVolumeTierUploadLocations(topoInfo *master_pb.TopologyInfo, vid needle.VolumeId, collection string, writer io.Writer) []wdclient.Location {
	var tiered, local []wdclient.Location
	eachDataNode(topoInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		for _, disk := range dn.DiskInfos {
			for _, vi := range disk.VolumeInfos {
				if needle.VolumeId(vi.Id) == vid && vi.Collection == collection {
					fmt.Fprintf(writer, "find volume %d from Url:%s, GrpcPort:%d, DC:%s\n", vid, dn.Id, dn.GrpcPort, string(dc))
					loc := wdclient.Location{
						Url:        dn.Id,
						PublicUrl:  dn.Id,
						GrpcPort:   int(dn.GrpcPort),
						DataCenter: string(dc),
					}
					if vi.RemoteStorageName != "" {
						tiered = append(tiered, loc)
					} else {
						local = append(local, loc)
					}
				}
			}
		}
	})
	return append(tiered, local...)
}

func uploadDatToRemoteTier(grpcDialOption grpc.DialOption, writer io.Writer, volumeId needle.VolumeId, collection string, sourceVolumeServer pb.ServerAddress, dest string, keepLocalDatFile bool, concurrency int) error {

	err := operation.WithVolumeServerClient(true, sourceVolumeServer, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		stream, copyErr := volumeServerClient.VolumeTierMoveDatToRemote(context.Background(), &volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId:               uint32(volumeId),
			Collection:             collection,
			DestinationBackendName: dest,
			KeepLocalDatFile:       keepLocalDatFile,
			Concurrency:            int32(concurrency),
		})

		if stream == nil {
			if copyErr == nil {
				// when the volume is already uploaded, VolumeTierMoveDatToRemote will return nil stream and nil error
				// so we should directly return in this caseAdd commentMore actions
				fmt.Fprintf(writer, "volume %v already uploaded", volumeId)
				return nil
			} else {
				return copyErr
			}
		}
		var lastProcessed int64
		for {
			resp, recvErr := stream.Recv()
			if recvErr != nil {
				if recvErr == io.EOF {
					break
				} else {
					return recvErr
				}
			}

			processingSpeed := float64(resp.Processed-lastProcessed) / 1024.0 / 1024.0

			fmt.Fprintf(writer, "volume %d copied %.2f%%, %d bytes, %.2fMB/s\n", volumeId, resp.ProcessedPercentage, resp.Processed, processingSpeed)

			lastProcessed = resp.Processed
		}

		return copyErr
	})

	return err

}
