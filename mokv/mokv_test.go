package mokv_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/dynamic-calm/mokv/client"
	"github.com/dynamic-calm/mokv/mokv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestRunE2E(t *testing.T) {
	ctx := t.Context()
	cfg := newConfig(t, "node-0", true)
	startNode(t, ctx, cfg)

	c, err := client.New(fmt.Sprintf("%s://127.0.0.1:%d", client.Scheme, cfg.RPCPort))
	if err != nil {
		t.Fatalf("client.New() = %v, want nil", err)
	}
	defer func() { _ = c.Close() }()

	value := []byte("test")
	if err := c.Set(ctx, "test", value, 5*time.Second); err != nil {
		t.Fatalf("Set() = %v, want nil", err)
	}
	got, err := c.Get(ctx, "test")
	if err != nil {
		t.Fatalf("Get(%q) error = %v", "test", err)
	}
	if !bytes.Equal(got, value) {
		t.Errorf("Get(%q) = %q, want %q", "test", got, value)
	}

	servers, err := c.Servers(ctx)
	if err != nil {
		t.Fatalf("Servers() error = %v", err)
	}
	if len(servers) != 1 {
		t.Errorf("len(Servers()) = %d, want 1", len(servers))
	}

	res, err := http.Get(fmt.Sprintf("http://localhost:%d/metrics", cfg.MetricsPort))
	if err != nil {
		t.Fatalf("GET /metrics error = %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Errorf("GET /metrics status = %d, want %d", res.StatusCode, http.StatusOK)
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		bootstrap bool
		service   string
		want      healthpb.HealthCheckResponse_ServingStatus
	}{
		{
			name:      "LiveWithLeader",
			bootstrap: true,
			service:   "",
			want:      healthpb.HealthCheckResponse_SERVING,
		},
		{
			name:      "LiveWithoutLeader",
			bootstrap: false,
			service:   "",
			want:      healthpb.HealthCheckResponse_SERVING,
		},
		{
			name:      "ReadyWithLeader",
			bootstrap: true,
			service:   kvService,
			want:      healthpb.HealthCheckResponse_SERVING,
		},
		{
			name:      "NotReadyWithoutLeader",
			bootstrap: false,
			service:   kvService,
			want:      healthpb.HealthCheckResponse_NOT_SERVING,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := newConfig(t, "node-0", tc.bootstrap)
			startNode(t, t.Context(), cfg)
			waitForStatus(t, watchHealth(t, cfg, tc.service), tc.want)
		})
	}
}

func TestHealthOnShutdown(t *testing.T) {
	t.Parallel()

	ctx, stop := context.WithCancel(t.Context())
	cfg := newConfig(t, "node-0", true)
	startNode(t, ctx, cfg)
	stream := watchHealth(t, cfg, kvService)
	waitForStatus(t, stream, healthpb.HealthCheckResponse_SERVING)

	stop()
	waitForStatus(t, stream, healthpb.HealthCheckResponse_NOT_SERVING)
}

func TestLeaderShutdown(t *testing.T) {
	t.Parallel()

	leaderCtx, stopLeader := context.WithCancel(t.Context())
	leader := newConfig(t, "node-0", true)
	startNode(t, leaderCtx, leader)
	followers := []*mokv.Config{newConfig(t, "node-1", false), newConfig(t, "node-2", false)}
	for _, cfg := range followers {
		cfg.StartJoinAddrs = []string{leader.BindAddr}
		startNode(t, t.Context(), cfg)
	}
	for _, s := range waitForServers(t, followers[0], 3) {
		if s.IsLeader && s.ID != leader.NodeName {
			t.Fatalf("Setup: leader is %q, want %q", s.ID, leader.NodeName)
		}
	}

	stopLeader()

	for _, s := range waitForServers(t, followers[0], 2) {
		if s.ID == leader.NodeName {
			t.Errorf("Servers() after the leader shut down contains %q, want it removed", s.ID)
		}
	}
}

func TestFollowersStartFirst(t *testing.T) {
	t.Parallel()

	leader := newConfig(t, "node-0", true)
	followers := []*mokv.Config{newConfig(t, "node-1", false), newConfig(t, "node-2", false)}
	for _, cfg := range followers {
		cfg.StartJoinAddrs = []string{leader.BindAddr}
		startNode(t, t.Context(), cfg)
	}
	startNode(t, t.Context(), leader)

	waitForServers(t, followers[0], 3)
}

const kvService = "api.KV"

func newConfig(t *testing.T, name string, bootstrap bool) *mokv.Config {
	t.Helper()
	ports := freePorts(t, 3)
	return &mokv.Config{
		DataDir:     t.TempDir(),
		NodeName:    name,
		BindAddr:    net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[0])),
		RPCPort:     ports[1],
		MetricsPort: ports[2],
		Bootstrap:   bootstrap,
	}
}

func startNode(t *testing.T, ctx context.Context, cfg *mokv.Config) {
	t.Helper()
	n, err := mokv.New(cfg)
	if err != nil {
		t.Fatalf("Setup: mokv.New(%q): %v", cfg.NodeName, err)
	}
	go func() { _ = n.Listen(ctx) }()
}

// waitForServers waits until the node at cfg sees want servers, one of them
// the leader.
func waitForServers(t *testing.T, cfg *mokv.Config, want int) []client.Server {
	t.Helper()
	c, err := client.New(fmt.Sprintf("127.0.0.1:%d", cfg.RPCPort))
	if err != nil {
		t.Fatalf("Setup: client.New(): %v", err)
	}
	defer func() { _ = c.Close() }()

	var servers []client.Server
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		servers, err = c.Servers(t.Context())
		hasLeader := slices.ContainsFunc(servers, func(s client.Server) bool { return s.IsLeader })
		if err == nil && len(servers) == want && hasLeader {
			return servers
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s Servers() = %+v, %v; want %d servers with a leader", cfg.NodeName, servers, err, want)
	return nil
}

func watchHealth(t *testing.T, cfg *mokv.Config, service string) healthpb.Health_WatchClient {
	t.Helper()
	conn, err := grpc.NewClient(
		fmt.Sprintf("127.0.0.1:%d", cfg.RPCPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("Setup: grpc.NewClient(): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := healthpb.NewHealthClient(conn).Watch(ctx, &healthpb.HealthCheckRequest{Service: service})
	if err != nil {
		t.Fatalf("Setup: Watch(%q): %v", service, err)
	}
	return stream
}

func waitForStatus(t *testing.T, stream healthpb.Health_WatchClient, want healthpb.HealthCheckResponse_ServingStatus) {
	t.Helper()
	for {
		res, err := stream.Recv()
		if err != nil {
			t.Fatalf("Watch() did not report %v before Recv() failed: %v", want, err)
		}
		if res.GetStatus() == want {
			return
		}
	}
}

func freePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, n)
	for i := range ports {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Setup: net.Listen(): %v", err)
		}
		defer func() { _ = ln.Close() }()
		ports[i] = ln.Addr().(*net.TCPAddr).Port
	}
	return ports
}
