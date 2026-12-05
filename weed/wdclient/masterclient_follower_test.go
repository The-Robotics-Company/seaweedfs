package wdclient

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// fakeClusterMaster answers KeepConnected and ListClusterNodes like a master:
// a follower names the leader and closes the stream, and knows no cluster
// nodes, since clients register with the leader alone.
type fakeClusterMaster struct {
	master_pb.UnimplementedSeaweedServer
	leader     pb.ServerAddress // empty when this master leads
	registered chan struct{}    // closed on the first registration
	release    chan struct{}    // the follower names the leader once closed
	listCalls  atomic.Int32
}

func newFakeClusterMaster() *fakeClusterMaster {
	return &fakeClusterMaster{registered: make(chan struct{}), release: make(chan struct{})}
}

func (s *fakeClusterMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	select {
	case <-s.registered:
	default:
		close(s.registered)
	}
	if s.leader != "" {
		select {
		case <-s.release:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		return stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: string(s.leader)}})
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (s *fakeClusterMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	s.listCalls.Add(1)
	resp := &master_pb.ListClusterNodesResponse{}
	if s.leader == "" {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: "filer1:8888"})
	}
	return resp, nil
}

// A client whose first configured master is a follower must not query it
// before it learns who leads: a follower answers ListClusterNodes from its own
// empty cluster list, so weed shell's cluster.ps printed "filers 0" after a
// leader failover.
func TestQueriesWaitForLeaderAfterFollowerRedirect(t *testing.T) {
	leader := newFakeClusterMaster()
	leaderAddr := startFakeMasterServer(t, leader)
	follower := newFakeClusterMaster()
	follower.leader = leaderAddr
	followerAddr := startFakeMasterServer(t, follower)

	mc := NewMasterClient(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"", "adminShell", "", "", "",
		*pb.ServerAddresses(string(followerAddr) + "," + string(leaderAddr)).ToServiceDiscovery(),
	)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go mc.KeepConnectedToMaster(ctx)

	select {
	case <-follower.registered:
	case <-time.After(5 * time.Second):
		t.Fatal("client never reached the follower")
	}

	// The follower holds its answer, as one does while the leader's address
	// is still a TLS dial away; a query issued meanwhile must wait it out.
	var nodes []*master_pb.ListClusterNodesResponse_ClusterNode
	done := make(chan error, 1)
	go func() {
		queryCtx, queryCancel := context.WithTimeout(ctx, 10*time.Second)
		defer queryCancel()
		done <- mc.WithClient(queryCtx, false, func(client master_pb.SeaweedClient) error {
			resp, err := client.ListClusterNodes(queryCtx, &master_pb.ListClusterNodesRequest{ClientType: "filer"})
			if err != nil {
				return err
			}
			nodes = resp.ClusterNodes
			return nil
		})
	}()
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && follower.listCalls.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	close(follower.release)

	if err := <-done; err != nil {
		t.Fatalf("ListClusterNodes: %v", err)
	}
	if n := follower.listCalls.Load(); n != 0 {
		t.Fatalf("follower was asked ListClusterNodes %d times before the redirect", n)
	}
	if len(nodes) != 1 {
		t.Fatalf("ListClusterNodes listed %d filers, want the leader's 1", len(nodes))
	}
	if m := mc.GetMaster(ctx); m != leaderAddr {
		t.Fatalf("GetMaster = %q, want leader %q", m, leaderAddr)
	}
}
