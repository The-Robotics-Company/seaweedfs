package shell

import (
	"io"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func tierUploadTopo(nodes map[string]*master_pb.VolumeInformationMessage) *master_pb.TopologyInfo {
	var dns []*master_pb.DataNodeInfo
	for _, id := range []string{"n1", "n2", "n3"} {
		vi, found := nodes[id]
		if !found {
			continue
		}
		dns = append(dns, &master_pb.DataNodeInfo{
			Id:        id,
			DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: []*master_pb.VolumeInformationMessage{vi}}},
		})
	}
	return &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{
			RackInfos: []*master_pb.RackInfo{{DataNodeInfos: dns}},
		}},
	}
}

// A replica that is already tiered must become the upload source, so a rerun
// after a partial failure reuses its remote object instead of uploading a
// second copy under a new key.
func TestCollectVolumeTierUploadLocationsPrefersTieredReplica(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1, Collection: "c"},
		"n2": {Id: 1, Collection: "c", RemoteStorageName: "s3.default", RemoteStorageKey: "some-key"},
		"n3": {Id: 1, Collection: "c"},
	})
	locations := collectVolumeTierUploadLocations(topo, needle.VolumeId(1), "c", io.Discard)
	if len(locations) != 3 {
		t.Fatalf("want 3 locations, got %d", len(locations))
	}
	if locations[0].Url != "n2" {
		t.Fatalf("want tiered replica n2 first, got %s", locations[0].Url)
	}
}

func TestCollectVolumeTierUploadLocationsFiltersCollection(t *testing.T) {
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{
		"n1": {Id: 1, Collection: "c"},
		"n2": {Id: 1, Collection: "other"},
	})
	if locations := collectVolumeTierUploadLocations(topo, needle.VolumeId(1), "c", io.Discard); len(locations) != 1 || locations[0].Url != "n1" {
		t.Fatalf("want only n1, got %+v", locations)
	}
}

// Each data center's full, quiet volumes are selected on their own, already tiered volumes never, and a full disk does not hold a volume back.
func TestCollectVolumeIdsForTierUpload(t *testing.T) {
	const limitMb = 100
	old := time.Now().Add(-2 * time.Hour).Unix()
	full := uint64(99 * 1024 * 1024)
	node := func(id string, free int64, vols ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {FreeVolumeCount: free, VolumeInfos: vols}}}
	}
	dc := func(id string, nodes ...*master_pb.DataNodeInfo) *master_pb.DataCenterInfo {
		return &master_pb.DataCenterInfo{Id: id, RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: nodes}}}
	}
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{
		dc("aws",
			node("a1", 0, &master_pb.VolumeInformationMessage{Id: 1, Size: full, ModifiedAtSecond: old}, &master_pb.VolumeInformationMessage{Id: 2, Size: full, ModifiedAtSecond: old, RemoteStorageName: "s3.aws"}),
			node("a2", 0, &master_pb.VolumeInformationMessage{Id: 1, Size: full, ModifiedAtSecond: old}, &master_pb.VolumeInformationMessage{Id: 3, Size: 1, ModifiedAtSecond: old}),
		),
		dc("gcp", node("g1", 5, &master_pb.VolumeInformationMessage{Id: 4, Size: full, ModifiedAtSecond: old}, &master_pb.VolumeInformationMessage{Id: 5, Size: full, ModifiedAtSecond: time.Now().Unix()})),
	}}
	for dataCenter, want := range map[string][]needle.VolumeId{"aws": {1}, "gcp": {4}, "": {1, 4}} {
		got, err := collectVolumeIdsForTierUpload(topo, limitMb, types.HardDriveType, dataCenter, "", 95, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("dataCenter %q: got %v, want %v", dataCenter, got, want)
		}
	}
}
