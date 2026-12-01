package topology

import (
	"maps"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
)

// A disk with no volumes/shards surfaces via DiskTags.
func TestToDataNodeInfoReportsEmptyPhysicalDisks(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dc := topo.GetOrCreateDataCenter("dc1")
	rack := dc.GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 1000})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 1000})

	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0, Type: "", MaxVolumeCount: 350},
		{DiskId: 1, Type: "", MaxVolumeCount: 350},
		{DiskId: 2, Type: "", MaxVolumeCount: 300}, // empty disk, never held a volume
	})

	info := dn.ToDataNodeInfo(VolumeFilter{})
	di, ok := info.DiskInfos[""]
	if !ok {
		t.Fatalf("missing HDD disk info")
	}
	if len(di.MaxVolumeCountByDisk) != 3 {
		t.Fatalf("want 3 physical disks reported, got %d", len(di.MaxVolumeCountByDisk))
	}

	split := di.SplitByPhysicalDisk()
	if len(split) != 3 {
		t.Fatalf("SplitByPhysicalDisk: want 3 disks including the empty one, got %d", len(split))
	}
	byID := map[uint32]*master_pb.DiskInfo{}
	for _, d := range split {
		byID[d.DiskId] = d
	}
	if byID[2] == nil {
		t.Fatalf("empty disk 2 not surfaced")
	}
	if byID[2].MaxVolumeCount != 300 || byID[2].VolumeCount != 0 {
		t.Errorf("empty disk 2: want max 300 / 0 volumes, got max %d / %d volumes",
			byID[2].MaxVolumeCount, byID[2].VolumeCount)
	}
}

// A max-0 (unavailable) disk stays listed when the node reports capacity.
func TestToDataNodeInfoKeepsZeroCapacityDisk(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dc := topo.GetOrCreateDataCenter("dc1")
	rack := dc.GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 700})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 700})

	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0, Type: "", MaxVolumeCount: 350},
		{DiskId: 1, Type: "", MaxVolumeCount: 350},
		{DiskId: 2, Type: "", MaxVolumeCount: 0}, // unavailable disk
	})

	di := dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos[""]
	if len(di.MaxVolumeCountByDisk) != 3 {
		t.Fatalf("want 3 physical disks (incl the zero-capacity one), got %d", len(di.MaxVolumeCountByDisk))
	}
}

// An older server sending no per-disk capacity leaves the map empty.
func TestToDataNodeInfoFallsBackWhenNoCapacityReported(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dc := topo.GetOrCreateDataCenter("dc1")
	rack := dc.GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 700})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 700})

	// Older server: DiskTags carry disk_id (+tags) but no type/max.
	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0},
		{DiskId: 1},
	})

	di := dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos[""]
	if len(di.MaxVolumeCountByDisk) != 0 {
		t.Fatalf("want no per-disk max (fallback), got %d", len(di.MaxVolumeCountByDisk))
	}
}

// Each disk's bytes reach the topology, so a full disk shows next to an empty one.
func TestToDataNodeInfoReportsDiskBytesPerDisk(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 20})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 20})
	dn.AdjustDiskUsageBytes(map[string]uint64{"": 1100}, map[string]uint64{"": 910})

	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0, MaxVolumeCount: 10, DiskTotalBytes: 100, DiskFreeBytes: 10},
		{DiskId: 1, MaxVolumeCount: 10, DiskTotalBytes: 1000, DiskFreeBytes: 900},
	})

	split := dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos[""].SplitByPhysicalDisk()
	if len(split) != 2 {
		t.Fatalf("want 2 disks, got %d", len(split))
	}
	want := map[uint32][2]uint64{0: {100, 10}, 1: {1000, 900}}
	for _, d := range split {
		if got := [2]uint64{d.DiskTotalBytes, d.DiskFreeBytes}; got != want[d.DiskId] {
			t.Errorf("disk %d total/free = %v, want %v", d.DiskId, got, want[d.DiskId])
		}
	}
}

// A server that reports no per-disk bytes leaves the maps unset, so readers fall back.
func TestToDataNodeInfoOmitsDiskBytesFromOlderServer(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 20})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 20})

	dn.UpdateDiskTags([]*master_pb.DiskTag{{DiskId: 0, MaxVolumeCount: 10}, {DiskId: 1, MaxVolumeCount: 10}})

	di := dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos[""]
	if di.DiskTotalBytesByDisk != nil || di.DiskFreeBytesByDisk != nil {
		t.Errorf("want no per-disk bytes, got total %v free %v", di.DiskTotalBytesByDisk, di.DiskFreeBytesByDisk)
	}
}

// Each disk type's maps list only the disks of that type.
func TestToDataNodeInfoKeepsDiskBytesPerDiskType(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 10, "ssd": 10})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 10, "ssd": 10})

	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0, Type: "", MaxVolumeCount: 10, DiskTotalBytes: 100, DiskFreeBytes: 10},
		{DiskId: 1, Type: "ssd", MaxVolumeCount: 10, DiskTotalBytes: 1000, DiskFreeBytes: 900},
	})

	infos := dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos
	for diskType, want := range map[string]map[uint32]uint64{"": {0: 100}, "ssd": {1: 1000}} {
		di, ok := infos[diskType]
		if !ok {
			t.Fatalf("missing %q disk info", diskType)
		}
		if !maps.Equal(di.DiskTotalBytesByDisk, want) {
			t.Errorf("%q total bytes by disk = %v, want %v", diskType, di.DiskTotalBytesByDisk, want)
		}
	}
}

// A heartbeat without DiskTags keeps the last bytes; a full one drops a removed disk.
func TestUpdateDiskTagsKeepsDiskBytesUntilNextFullHeartbeat(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 34534, 0, "127.0.0.1", "", map[string]uint32{"": 20})
	dn.AdjustMaxVolumeCounts(map[string]uint32{"": 20})
	totalBytes := func() map[uint32]uint64 { return dn.ToDataNodeInfo(VolumeFilter{}).DiskInfos[""].DiskTotalBytesByDisk }

	dn.UpdateDiskTags([]*master_pb.DiskTag{
		{DiskId: 0, MaxVolumeCount: 10, DiskTotalBytes: 100, DiskFreeBytes: 10},
		{DiskId: 1, MaxVolumeCount: 10, DiskTotalBytes: 1000, DiskFreeBytes: 900},
	})
	dn.UpdateDiskTags(nil)
	if got, want := totalBytes(), map[uint32]uint64{0: 100, 1: 1000}; !maps.Equal(got, want) {
		t.Errorf("after a heartbeat without DiskTags: total bytes by disk = %v, want %v", got, want)
	}

	dn.UpdateDiskTags([]*master_pb.DiskTag{{DiskId: 0, MaxVolumeCount: 10, DiskTotalBytes: 100, DiskFreeBytes: 10}})
	if got, want := totalBytes(), map[uint32]uint64{0: 100}; !maps.Equal(got, want) {
		t.Errorf("after disk 1 was removed: total bytes by disk = %v, want %v", got, want)
	}
}
