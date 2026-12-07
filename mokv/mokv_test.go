package mokv_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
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
	cfg := startNode(t, ctx, true)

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
			cfg := startNode(t, t.Context(), tc.bootstrap)
			waitForStatus(t, watchHealth(t, cfg, tc.service), tc.want)
		})
	}
}

func TestHealthOnShutdown(t *testing.T) {
	t.Parallel()

	ctx, stop := context.WithCancel(t.Context())
	cfg := startNode(t, ctx, true)
	stream := watchHealth(t, cfg, kvService)
	waitForStatus(t, stream, healthpb.HealthCheckResponse_SERVING)

	stop()
	waitForStatus(t, stream, healthpb.HealthCheckResponse_NOT_SERVING)
}

const kvService = "api.KV"

func startNode(t *testing.T, ctx context.Context, bootstrap bool) *mokv.Config {
	t.Helper()
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatalf("Setup: os.Hostname(): %v", err)
	}
	ports := freePorts(t, 3)
	cfg := &mokv.Config{
		DataDir:     t.TempDir(),
		NodeName:    hostname,
		BindAddr:    net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[0])),
		RPCPort:     ports[1],
		MetricsPort: ports[2],
		Bootstrap:   bootstrap,
	}
	n, err := mokv.New(cfg)
	if err != nil {
		t.Fatalf("Setup: mokv.New(): %v", err)
	}
	go func() { _ = n.Listen(ctx) }()
	return cfg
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
