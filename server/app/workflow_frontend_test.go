package app

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/donutnomad/taskq/matching"
	"github.com/donutnomad/taskq/membership"
	"github.com/donutnomad/tenuto/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type queueInfoServer struct {
	matching.UnimplementedMatchingServiceServer
}

func (queueInfoServer) GetQueueInfo(context.Context, *matching.GetQueueInfoRequest) (*matching.GetQueueInfoResponse, error) {
	return &matching.GetQueueInfoResponse{NumPartitions: 1, NumReadPartitions: 1, NumWritePartitions: 1}, nil
}

// 刚停止的副本还在成员表里、workflow queue 归它时，启动等到它从成员表消失，再向存活的副本查询；一直连不上时在启动期限到时失败。
func TestStartupWaitsForStoppedMemberToLeave(t *testing.T) {
	t.Parallel()
	member := func(address string) []membership.MemberRecord {
		addr, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		return []membership.MemberRecord{{ServiceName: "matching", RPCAddress: addr.IP, RPCPort: uint16(addr.Port)}}
	}
	listen := func() net.Listener {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return listener
	}
	stopped := listen()
	_ = stopped.Close()
	alive := listen()
	server := grpc.NewServer()
	matching.RegisterMatchingServiceServer(server, queueInfoServer{})
	go func() { _ = server.Serve(alive) }()
	defer server.Stop()

	store := &fakeMemberStore{members: member(stopped.Addr().String())}
	monitor := membership.NewMonitorWithConfig(membership.MonitorConfig{WatchedServices: []string{"matching"}, Store: store, PollInterval: 20 * time.Millisecond, ReplicaPoints: 10})
	monitor.Start()
	defer monitor.Stop()
	a := &application{monitor: monitor, telemetry: telemetry.Resolve(telemetry.Providers{}), cfg: Config{TaskQ: TaskQConfig{ServiceName: "matching", WorkflowQueue: "workflow-tasks", PollTimeout: time.Second}}}
	dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if client, err := a.openWorkflowFrontend(ctx, dial); err == nil {
		client.Close()
		t.Fatal("startup succeeded while the only member does not answer")
	}

	time.AfterFunc(300*time.Millisecond, func() { store.SetMembers(member(alive.Addr().String())) })
	ctx, cancel = context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client, err := a.openWorkflowFrontend(ctx, dial)
	if err != nil {
		t.Fatal(err)
	}
	client.Close()
}
