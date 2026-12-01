package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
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

// An unset -disk must not become an hdd-only filter: flag.String always
// returns a non-nil pointer and ToDiskType("") is the hdd type.
func TestTierUploadDiskTypeEmptyMeansAnyDisk(t *testing.T) {
	if got := tierUploadDiskType(""); got != nil {
		t.Fatalf("want nil disk filter for empty -disk, got %v", *got)
	}
}

func TestTierUploadDiskType(t *testing.T) {
	for disk, want := range map[string]types.DiskType{
		"hdd":     types.HardDriveType,
		"ssd":     types.SsdType,
		"nvme":    types.NvmeType,
		"archive": types.DiskType("archive"),
	} {
		got := tierUploadDiskType(disk)
		if got == nil || *got != want {
			t.Fatalf("tierUploadDiskType(%q) = %v, want %q", disk, got, want)
		}
	}
}

// The destination check must accept exactly the names the volume server can
// resolve: every "type.id" pair plus the bare type alias for id "default".
func TestTierUploadBackendNames(t *testing.T) {
	backends := []*master_pb.StorageBackend{
		{Type: "s3", Id: "default"},
		{Type: "s3", Id: "telegram"},
		{Type: "azure", Id: "archive"},
		nil,
		{Type: "", Id: "broken"},
	}
	names := tierUploadBackendNames(backends)
	for _, want := range []string{"s3.default", "s3", "s3.telegram", "azure.archive"} {
		if !names[want] {
			t.Fatalf("want backend name %q accepted, got %v", want, names)
		}
	}
	for _, unwanted := range []string{"azure", "s3.", "telegram", "broken.x"} {
		if names[unwanted] {
			t.Fatalf("backend name %q must not be accepted, got %v", unwanted, names)
		}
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
		dc("gcp", node("g1", 5, &master_pb.VolumeInformationMessage{Id: 4, Size: full, ModifiedAtSecond: old}, &master_pb.VolumeInformationMessage{Id: 5, Size: full, ModifiedAtSecond: time.Now().Unix()}, &master_pb.VolumeInformationMessage{Id: 6, Size: full, ModifiedAtSecond: old, DiskType: "ssd"})),
	}}
	hdd := types.HardDriveType
	for _, tc := range []struct {
		dataCenter string
		disk       *types.DiskType
		want       []needle.VolumeId
	}{
		{"aws", &hdd, []needle.VolumeId{1}},
		{"gcp", &hdd, []needle.VolumeId{4}},
		{"", &hdd, []needle.VolumeId{1, 4}},
		{"gcp", nil, []needle.VolumeId{4, 6}},
		{"", nil, []needle.VolumeId{1, 4, 6}},
	} {
		got, err := collectVolumeIdsForTierUpload(topo, limitMb, tc.disk, tc.dataCenter, "", 95, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("dataCenter %q disk %v: got %v, want %v", tc.dataCenter, tc.disk, got, tc.want)
		}
	}
}

// tierUploadCluster serves one master and one fake volume server per node, so
// volume.tier.upload runs end to end against them.
type tierUploadCluster struct {
	fakeDiscoveryServer
	mu         sync.Mutex
	nodes      []*master_pb.DataNodeInfo
	status     map[string]*volume_server_pb.VolumeStatusResponse // node name -> replica state before the run
	failMark   map[string]bool                                   // node name -> VolumeMarkReadonly applies the mark, then fails
	failUpload map[uint32]error
	// tierOnFail makes a failed upload leave the source tiered, as when the
	// stream breaks after the remote copy is attached
	tierOnFail bool
	tiered     map[string]bool // node name -> replica lists a remote file
	// ReadVolumeFileStatus fails, always or once an upload ran
	failStatus, failStatusAfterUpload bool
	uploads                           []uint32
	calls                             []string // "readonly n1", "writable n1", "unmount n2", ...
	// overlap holds each upload until that many run at once, or for a second
	overlap    int
	running    int
	peak       int
	serverPeak int
	inFlight   map[string]int
}

type tierUploadVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	cluster *tierUploadCluster
	name    string
}

func (s *tierUploadVolumeServer) record(call string) {
	s.cluster.mu.Lock()
	defer s.cluster.mu.Unlock()
	s.cluster.calls = append(s.cluster.calls, call+" "+s.name)
}

func (s *tierUploadVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	s.cluster.mu.Lock()
	defer s.cluster.mu.Unlock()
	if status, found := s.cluster.status[s.name]; found {
		return status, nil
	}
	return &volume_server_pb.VolumeStatusResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	if req.CanDelete {
		s.record("readonly-candelete")
		return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
	}
	s.record("readonly")
	if s.cluster.failMark[s.name] {
		return nil, fmt.Errorf("master unreachable")
	}
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.record("writable")
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeUnmount(context.Context, *volume_server_pb.VolumeUnmountRequest) (*volume_server_pb.VolumeUnmountResponse, error) {
	s.record("unmount")
	return &volume_server_pb.VolumeUnmountResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeMount(context.Context, *volume_server_pb.VolumeMountRequest) (*volume_server_pb.VolumeMountResponse, error) {
	s.record("mount")
	return &volume_server_pb.VolumeMountResponse{}, nil
}

func (s *tierUploadVolumeServer) VolumeTierMoveDatToRemote(req *volume_server_pb.VolumeTierMoveDatToRemoteRequest, _ volume_server_pb.VolumeServer_VolumeTierMoveDatToRemoteServer) error {
	c := s.cluster
	c.mu.Lock()
	c.uploads = append(c.uploads, req.VolumeId)
	c.running++
	c.inFlight[s.name]++
	c.peak = max(c.peak, c.running)
	c.serverPeak = max(c.serverPeak, c.inFlight[s.name])
	c.mu.Unlock()
	for deadline := time.Now().Add(time.Second); ; time.Sleep(time.Millisecond) {
		c.mu.Lock()
		done := c.peak >= c.overlap || time.Now().After(deadline)
		c.mu.Unlock()
		if done {
			break
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running--
	c.inFlight[s.name]--
	if err := c.failUpload[req.VolumeId]; err != nil {
		c.tiered[s.name] = c.tierOnFail
		return err
	}
	return nil
}

func (s *tierUploadVolumeServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	s.record("copy")
	return nil
}

func (s *tierUploadVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	s.cluster.mu.Lock()
	defer s.cluster.mu.Unlock()
	if s.cluster.failStatus || s.cluster.failStatusAfterUpload && len(s.cluster.uploads) > 0 {
		return nil, fmt.Errorf("status unavailable")
	}
	info := &volume_server_pb.VolumeInfo{}
	if s.cluster.tiered[s.name] {
		info.Files = []*volume_server_pb.RemoteFile{{BackendType: "s3", BackendId: "default", Key: "key"}}
	}
	return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeInfo: info}, nil
}

func (c *tierUploadCluster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{StorageBackends: []*master_pb.StorageBackend{{Type: "s3", Id: "default"}}}, nil
}

func (c *tierUploadCluster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{VolumeSizeLimitMb: 1, TopologyInfo: &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{DataNodeInfos: c.nodes}}}},
	}}, nil
}

func serveTierUploadTest(t *testing.T, register func(*grpc.Server)) int {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().(*net.TCPAddr).Port
}

// newTierUploadCluster starts nodes n1, n2, ..., one per entry of volumes,
// each holding full, quiet replicas of the given volumes.
func newTierUploadCluster(t *testing.T, volumes ...[]*master_pb.VolumeInformationMessage) (*CommandEnv, *tierUploadCluster) {
	t.Helper()
	c := &tierUploadCluster{status: make(map[string]*volume_server_pb.VolumeStatusResponse), failMark: make(map[string]bool), tiered: make(map[string]bool), failUpload: make(map[uint32]error), inFlight: make(map[string]int)}
	for i, vols := range volumes {
		name := fmt.Sprintf("n%d", i+1)
		port := serveTierUploadTest(t, func(srv *grpc.Server) {
			volume_server_pb.RegisterVolumeServerServer(srv, &tierUploadVolumeServer{cluster: c, name: name})
		})
		for _, v := range vols {
			v.Size, v.ModifiedAtSecond = 1024*1024, 1
		}
		c.nodes = append(c.nodes, &master_pb.DataNodeInfo{
			Id:        fmt.Sprintf("127.0.0.1:%d", port),
			GrpcPort:  uint32(port),
			DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: vols}},
		})
	}
	port := serveTierUploadTest(t, func(srv *grpc.Server) { master_pb.RegisterSeaweedServer(srv, c) })
	c.leader = fmt.Sprintf("127.0.0.1:0.%d", port)
	commandEnv, cancel := discoveryEnv(c.leader, 10*time.Second)
	t.Cleanup(cancel)
	commandEnv.noLock = true
	return commandEnv, c
}

func (c *tierUploadCluster) result() (uploads []uint32, calls []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.uploads), slices.Clone(c.calls)
}

var errUploadFailed = errors.New("backend unavailable")

func twoReplicasOfVolume7() [][]*master_pb.VolumeInformationMessage {
	return [][]*master_pb.VolumeInformationMessage{{{Id: 7, Collection: "c"}}, {{Id: 7, Collection: "c"}}}
}

func runTierUploadVolume7(t *testing.T, commandEnv *CommandEnv) error {
	t.Helper()
	return (&commandVolumeTierUpload{}).Do([]string{"-volumeId=7", "-collection=c", "-dest=s3.default"}, commandEnv, io.Discard)
}

// A failed upload puts every replica back exactly as it was, by the reasons
// VolumeStatus gave for its read-only state before the freeze.
func TestTierUploadRestoresReplicasAfterFailedUpload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  *volume_server_pb.VolumeStatusResponse
		restore []string
	}{
		{"writable", &volume_server_pb.VolumeStatusResponse{}, []string{"writable n2"}},
		{"readonly", &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, NoWriteOrDelete: true}, nil},
		{"readonly can delete", &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, NoWriteCanDelete: true}, []string{"readonly-candelete n2"}},
		{"disk space low", &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, DiskSpaceLow: true}, []string{"writable n2"}},
		{"readonly can delete on a low disk", &volume_server_pb.VolumeStatusResponse{IsReadOnly: true, NoWriteCanDelete: true, DiskSpaceLow: true}, []string{"readonly-candelete n2"}},
		// a server that predates the reasons reloads its persisted state
		{"readonly on an old server", &volume_server_pb.VolumeStatusResponse{IsReadOnly: true}, []string{"unmount n2", "mount n2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
			c.status["n2"] = tc.status
			c.failUpload[7] = errUploadFailed
			if err := runTierUploadVolume7(t, commandEnv); err == nil || !strings.Contains(err.Error(), "backend unavailable") {
				t.Fatalf("want the upload error, got %v", err)
			}
			want := append([]string{"readonly n1", "readonly n2", "writable n1"}, tc.restore...)
			if _, calls := c.result(); !slices.Equal(calls, want) {
				t.Fatalf("want %v, got %v", want, calls)
			}
		})
	}
}

// A mark that fails may still have been applied, so the replica it was sent
// to is restored along with the ones frozen before it.
func TestTierUploadRestoresReplicasAfterFailedFreeze(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.failMark["n2"] = true
	if err := runTierUploadVolume7(t, commandEnv); err == nil || !strings.Contains(err.Error(), "master unreachable") {
		t.Fatalf("want the mark error, got %v", err)
	}
	want := []string{"readonly n1", "readonly n2", "writable n1", "writable n2"}
	if uploads, calls := c.result(); len(uploads) != 0 || !slices.Equal(calls, want) {
		t.Fatalf("want no upload and calls %v, got uploads %v, calls %v", want, uploads, calls)
	}
}

// A source that switched to the remote copy before the call failed keeps all
// replicas frozen, so none takes a delete the others miss before a rerun.
func TestTierUploadKeepsReplicasFrozenWhenSourceTiered(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.failUpload[7] = errUploadFailed
	c.tierOnFail = true
	assertTierUploadLeavesReplicasFrozen(t, commandEnv, c, "replicas are left read-only")
}

// A replica frozen by an earlier run whose source was already tiered stays
// frozen when this run fails to freeze another one. The source is found from
// the replicas themselves, as the topology may not list it as tiered yet.
func TestTierUploadKeepsReplicasFrozenWhenFreezeFailsOnTieredSource(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.tiered["n2"] = true
	c.failMark["n1"] = true
	assertTierUploadLeavesReplicasFrozen(t, commandEnv, c, "rerun to finish")
}

// A broken stream says nothing about the server's copy, which may attach the
// remote file after the source status was read, so every replica stays frozen.
func TestTierUploadKeepsReplicasFrozenWhenStreamBreaks(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.Canceled, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
			c.failUpload[7] = status.Error(code, "stream broken")
			assertTierUploadLeavesReplicasFrozen(t, commandEnv, c, "rerun to finish")
		})
	}
}

// A source whose .vif names the remote copy while it still reads the local
// .dat refuses every upload, so a rerun cannot help: the error names the fix.
func TestTierUploadNamesRemountWhenRemoteCopyAlreadyRecorded(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.tiered["n1"] = true
	c.failUpload[7] = errors.New("destination s3.default already exists")
	assertTierUploadLeavesReplicasFrozen(t, commandEnv, c, "volume.unmount and volume.mount")
}

// The replicas' status is read before any is frozen, so a failed read changes
// nothing.
func TestTierUploadStopsWhenReplicaStatusFails(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.failStatus = true
	if err := runTierUploadVolume7(t, commandEnv); err == nil || !strings.Contains(err.Error(), "status unavailable") {
		t.Fatalf("want the status error, got %v", err)
	}
	if _, calls := c.result(); len(calls) != 0 {
		t.Fatalf("want no replica touched, got %v", calls)
	}
}

// A successful upload copies the source's metadata onto the other replica,
// then lets the source take deletes as the copies do.
func TestTierUploadCopiesMetadataToOtherReplicas(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	if err := runTierUploadVolume7(t, commandEnv); err != nil {
		t.Fatal(err)
	}
	want := []string{"readonly n1", "readonly n2", "copy n2", "readonly-candelete n1"}
	if uploads, calls := c.result(); !slices.Equal(uploads, []uint32{7}) || !slices.Equal(calls, want) {
		t.Fatalf("want upload of 7 and calls %v, got uploads %v, calls %v", want, uploads, calls)
	}
}

// Without the source status the shell cannot tell whether the source still
// reads its local copy, so it keeps every replica frozen.
func TestTierUploadKeepsReplicasFrozenWhenSourceStatusFails(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	c.failUpload[7] = errUploadFailed
	c.failStatusAfterUpload = true
	assertTierUploadLeavesReplicasFrozen(t, commandEnv, c, "status unavailable")
}

func assertTierUploadLeavesReplicasFrozen(t *testing.T, commandEnv *CommandEnv, c *tierUploadCluster, wantErr string) {
	t.Helper()
	if err := runTierUploadVolume7(t, commandEnv); err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("want an error containing %q, got %v", wantErr, err)
	}
	if _, calls := c.result(); !slices.Equal(slices.Sorted(slices.Values(calls)), []string{"readonly n1", "readonly n2"}) {
		t.Fatalf("want both replicas left frozen, got %v", calls)
	}
}

// The batch selects volumes on a disk with no free volume slot, in volume id
// order, and keeps going past a failed volume. -disk=hdd leaves ssd volume 4 out.
func TestTierUploadBatchContinuesPastFailedVolume(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, []*master_pb.VolumeInformationMessage{
		{Id: 3, Collection: "c"},
		{Id: 1, Collection: "c"},
		{Id: 2, Collection: "c"},
		{Id: 4, Collection: "c", DiskType: "ssd"},
	})
	c.failUpload[1] = errUploadFailed
	var out bytes.Buffer
	err := (&commandVolumeTierUpload{}).Do([]string{"-collection=c", "-dest=s3.default", "-quietFor=1h", "-disk=hdd"}, commandEnv, &out)
	if err == nil || !strings.HasPrefix(err.Error(), "volume 1: ") || strings.Contains(err.Error(), "volume 2: ") {
		t.Fatalf("want an error for volume 1 only, got %v", err)
	}
	if !strings.Contains(out.String(), "volume 1 tier upload failed: ") {
		t.Fatalf("want the volume 1 failure printed, got %q", out.String())
	}
	if uploads, _ := c.result(); !slices.Equal(uploads, []uint32{1, 2, 3}) {
		t.Fatalf("want uploads of 1, 2 and 3, got %v", uploads)
	}
}

// Volumes 1 and 2 share n1, so they upload one after the other, while volume
// 3 uploads from n2 alongside them. The fake holds each upload until three
// run at once, so a batch that ran 1 and 2 together could not miss it.
func TestTierUploadBatchUploadsOneVolumePerServer(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t,
		[]*master_pb.VolumeInformationMessage{{Id: 1, Collection: "c"}, {Id: 2, Collection: "c"}},
		[]*master_pb.VolumeInformationMessage{{Id: 3, Collection: "c"}},
	)
	c.overlap = 3
	c.failUpload[1] = errUploadFailed
	err := (&commandVolumeTierUpload{}).Do([]string{"-collection=c", "-dest=s3.default", "-quietFor=1h", "-maxParallelization=3"}, commandEnv, io.Discard)
	if err == nil || !strings.HasPrefix(err.Error(), "volume 1: ") || strings.Contains(err.Error(), "volume 2: ") || strings.Contains(err.Error(), "volume 3: ") {
		t.Fatalf("want an error for volume 1 only, got %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peak != 2 || c.serverPeak != 1 || len(c.uploads) != 3 {
		t.Fatalf("want 3 uploads, 2 at once, one per server, got %v, %d at once, %d per server", c.uploads, c.peak, c.serverPeak)
	}
}

// The default uploads one volume at a time, in volume order.
func TestTierUploadBatchIsSerialByDefault(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t,
		[]*master_pb.VolumeInformationMessage{{Id: 3, Collection: "c"}, {Id: 1, Collection: "c"}},
		[]*master_pb.VolumeInformationMessage{{Id: 2, Collection: "c"}, {Id: 4, Collection: "c"}},
	)
	if err := (&commandVolumeTierUpload{}).Do([]string{"-collection=c", "-dest=s3.default", "-quietFor=1h"}, commandEnv, io.Discard); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.Equal(c.uploads, []uint32{1, 2, 3, 4}) || c.peak != 1 {
		t.Fatalf("want uploads 1 to 4 one at a time, got %v with %d at once", c.uploads, c.peak)
	}
}

func TestTierUploadRejectsZeroParallelization(t *testing.T) {
	if err := (&commandVolumeTierUpload{}).Do([]string{"-dest=s3.default", "-maxParallelization=0"}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "-maxParallelization must be at least 1") {
		t.Fatalf("want a -maxParallelization error, got %v", err)
	}
}

func TestPickTierUploadSources(t *testing.T) {
	// volumes 1, 2 and 4 on n1 and n2, volume 3 on n1 only; n1's replica of
	// volume 4 is already tiered, so it wins over the less busy n2
	topo := tierUploadTopo(map[string]*master_pb.VolumeInformationMessage{"n1": {Id: 1}, "n2": {Id: 1}})
	for _, dn := range topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos {
		vols := []*master_pb.VolumeInformationMessage{{Id: 2}, {Id: 4}}
		if dn.Id == "n1" {
			vols[1].RemoteStorageName = "s3.default"
			vols = append(vols, &master_pb.VolumeInformationMessage{Id: 3})
		}
		dn.DiskInfos[""].VolumeInfos = append(dn.DiskInfos[""].VolumeInfos, vols...)
	}
	got := pickTierUploadSources(topo, []needle.VolumeId{1, 2, 3, 4, 5}, "")
	want := map[needle.VolumeId]string{1: "n1", 2: "n2", 3: "n1", 4: "n1"}
	if !maps.Equal(got, want) {
		t.Fatalf("want %v, got %v", want, got)
	}
}

func TestSelectVolumesForDiskUsage(t *testing.T) {
	vol := func(id uint32, modifiedAt int64) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, Size: 40, ModifiedAtSecond: modifiedAt}
	}
	remote := vol(4, 1)
	remote.RemoteStorageName = "s3.default"
	big := func(id uint32, modifiedAt int64) *master_pb.VolumeInformationMessage {
		v := vol(id, modifiedAt)
		v.Size = 100
		return v
	}
	superBlockOnly := vol(1, 1)
	superBlockOnly.Size = super_block.SuperBlockSize
	remoteBig := big(1, 1)
	remoteBig.RemoteStorageName = "s3.default"
	node := func(id string, disks ...*master_pb.DiskInfo) *master_pb.DataNodeInfo {
		dn := &master_pb.DataNodeInfo{Id: id, DiskInfos: make(map[string]*master_pb.DiskInfo)}
		for i, d := range disks {
			d.DiskId = uint32(i)
			for _, v := range d.VolumeInfos {
				v.DiskId = d.DiskId
			}
			dn.DiskInfos[fmt.Sprint(i)] = d
		}
		return dn
	}
	disk := func(total, free uint64, vols ...*master_pb.VolumeInformationMessage) *master_pb.DiskInfo {
		return &master_pb.DiskInfo{DiskTotalBytes: total, DiskFreeBytes: free, VolumeInfos: vols}
	}
	topo := func(nodes ...*master_pb.DataNodeInfo) *master_pb.TopologyInfo {
		return &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{DataNodeInfos: nodes}}}}}
	}
	// n1: 95% used; 4 is already remote and 5 is not a candidate.
	// n2: 99% used, fullest, so drained first; it shares volume 2 with n1.
	// n3: 50% used. n4: reports no capacity.
	cluster := topo(
		node("n1", disk(1000, 50, vol(1, 30), vol(2, 10), vol(3, 20), remote, vol(5, 2), vol(6, 40))),
		node("n2", disk(1000, 10, vol(8, 1), vol(9, 2), vol(10, 3), vol(11, 4), vol(2, 10))),
		node("n3", disk(1000, 500, vol(7, 1))),
		node("n4", disk(0, 0, vol(12, 1))),
	)
	candidates := []needle.VolumeId{1, 2, 3, 6, 7, 8, 9, 10, 11, 12}
	for _, tc := range []struct {
		name         string
		topo         *master_pb.TopologyInfo
		candidates   []needle.VolumeId
		usagePercent int
		want         []needle.VolumeId
	}{
		// n2 frees 135 bytes (990 - 855): 8, 9, 10, 11. n1 frees 95: 2, 3, 1
		{"oldest first down to 95% of the limit", cluster, candidates, 90, []needle.VolumeId{1, 2, 3, 8, 9, 10, 11}},
		// n2 frees 50 bytes (990 - 940): 8, 9. n1 is under 99%
		{"disks under the limit keep their volumes", cluster, candidates, 99, []needle.VolumeId{8, 9}},
		{"disk at the limit", cluster, []needle.VolumeId{7}, 50, []needle.VolumeId{7}},
		{"no candidate on the full disks", cluster, []needle.VolumeId{7, 12}, 90, nil},
		// a must free 95 bytes, b 65: volume 1 is enough for both
		{"a pick frees every replica", topo(
			node("a", disk(1000, 50, big(1, 1), big(2, 2))),
			node("b", disk(1000, 80, big(1, 1), big(3, 2))),
		), []needle.VolumeId{1, 2, 3}, 90, []needle.VolumeId{1}},
		// b's replica of volume 1 is already remote, so tiering 1 frees nothing there
		{"an already remote replica frees nothing", topo(
			node("a", disk(1000, 50, big(1, 1), big(2, 2))),
			node("b", disk(1000, 80, remoteBig, big(3, 2))),
		), []needle.VolumeId{1, 2, 3}, 90, []needle.VolumeId{1, 3}},
		// a must free 95 bytes: volume 1 holds only its super block and frees nothing
		{"an empty volume frees nothing", topo(
			node("a", disk(1000, 50, superBlockOnly, vol(2, 2), vol(3, 3), vol(4, 4))),
		), []needle.VolumeId{1, 2, 3, 4}, 90, []needle.VolumeId{2, 3, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := selectVolumesForDiskUsage(tc.topo, tc.candidates, tc.usagePercent)
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, got)
			}
		})
	}
}

// -diskUsageAbovePercent tiers the oldest volumes of a full disk, however far
// they are from the volume size limit, and leaves other disks alone.
func TestTierUploadDiskUsageTiersOldestVolumesOfFullDisk(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t,
		[]*master_pb.VolumeInformationMessage{{Id: 1}, {Id: 2}, {Id: 3}},
		[]*master_pb.VolumeInformationMessage{{Id: 4}},
	)
	const mb = 1024 * 1024
	full, roomy := c.nodes[0].DiskInfos[""], c.nodes[1].DiskInfos[""]
	// 90% used: draining to 80.75% frees 0.925MB, two half-full volumes
	full.DiskTotalBytes, full.DiskFreeBytes = 10*mb, 1*mb
	roomy.DiskTotalBytes, roomy.DiskFreeBytes = 10*mb, 9*mb
	for i, v := range append(full.VolumeInfos, roomy.VolumeInfos...) {
		v.Size, v.ModifiedAtSecond = mb/2, []int64{3, 1, 2, 1}[i]
	}
	if err := (&commandVolumeTierUpload{}).Do([]string{"-dest=s3.default", "-quietFor=1h", "-diskUsageAbovePercent=85"}, commandEnv, io.Discard); err != nil {
		t.Fatal(err)
	}
	if uploads, _ := c.result(); !slices.Equal(uploads, []uint32{2, 3}) {
		t.Fatalf("want uploads of 2 and 3, got %v", uploads)
	}
}

func TestTierUploadDiskUsageRejectsConflictingFlags(t *testing.T) {
	for _, tc := range []struct{ arg, wantErr string }{
		{"-keepLocalDatFile", "-keepLocalDatFile frees no disk space"},
		{"-fullPercent=90", "-fullPercent does not apply"},
	} {
		err := (&commandVolumeTierUpload{}).Do([]string{"-dest=s3.default", "-diskUsageAbovePercent=90", tc.arg}, nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Fatalf("%s: want an error containing %q, got %v", tc.arg, tc.wantErr, err)
		}
	}
	for _, args := range [][]string{
		{"-volumeId=7", "-diskUsageAbovePercent=90"},
		{"-volumeId=7", "-maxParallelization=2"},
	} {
		err := (&commandVolumeTierUpload{}).Do(append(args, "-dest=s3.default"), nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "not to -volumeId") {
			t.Fatalf("%v: want a -volumeId error, got %v", args, err)
		}
	}
	if err := (&commandVolumeTierUpload{}).Do([]string{"-dest=s3.default", "-diskUsageAbovePercent=100"}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "between 0 and 99") {
		t.Fatalf("want a range error, got %v", err)
	}
}

func TestTierUploadRequiresDest(t *testing.T) {
	commandEnv, c := newTierUploadCluster(t, twoReplicasOfVolume7()...)
	if err := (&commandVolumeTierUpload{}).Do([]string{"-volumeId=7"}, commandEnv, io.Discard); err == nil || !strings.Contains(err.Error(), "-dest") {
		t.Fatalf("want a -dest error, got %v", err)
	}
	if _, calls := c.result(); len(calls) > 0 {
		t.Fatalf("want no replica touched, got %v", calls)
	}
}

// With -dataCenter, a volume replicated across data centers uploads from a replica in that data center, so its bytes stay in that cloud.
func TestPickTierUploadSourcesStaysInDataCenter(t *testing.T) {
	node := func(id string, vids ...uint32) *master_pb.DataNodeInfo {
		var vols []*master_pb.VolumeInformationMessage
		for _, vid := range vids {
			vols = append(vols, &master_pb.VolumeInformationMessage{Id: vid})
		}
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: vols}}}
	}
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{
		{Id: "aws", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{node("b-aws", 1, 2)}}}},
		{Id: "gcp", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{node("a-gcp", 1, 2)}}}},
	}}
	got := pickTierUploadSources(topo, []needle.VolumeId{1, 2}, "aws")
	if got[1] != "b-aws" || got[2] != "b-aws" {
		t.Fatalf("want both volumes sourced from b-aws, got %v", got)
	}
}
