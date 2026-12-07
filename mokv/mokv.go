// Package mokv wires the parts of a mokv node together and runs them.
package mokv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/dynamic-calm/mokv/api"
	"github.com/dynamic-calm/mokv/consensus"
	"github.com/dynamic-calm/mokv/discovery"
	"github.com/dynamic-calm/mokv/kv"
	"github.com/dynamic-calm/mokv/server"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
	"github.com/soheilhy/cmux"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/sdk/metric"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/stats/opentelemetry"
)

const (
	expireInterval    = time.Second
	readinessInterval = time.Second
	reconcileInterval = 10 * time.Second
	drainTimeout      = 10 * time.Second
	shutdownTimeout   = 25 * time.Second
)

// Config configures a node.
type Config struct {
	// DataDir is where the Raft log and snapshots are stored.
	DataDir string
	// NodeName uniquely identifies the node in the cluster.
	NodeName string
	// BindAddr is the address Serf listens on. Its host is also the host
	// other nodes reach the RPC port at.
	BindAddr string
	// RPCPort is the port gRPC and Raft are served on.
	RPCPort int
	// MetricsPort is the port Prometheus metrics are served on.
	MetricsPort int
	// StartJoinAddrs are the Serf addresses of existing members to join.
	StartJoinAddrs []string
	// Bootstrap makes the node start a new cluster if it has no state.
	Bootstrap bool
}

// Node is a mokv node: the key-value service served over gRPC, replicated
// with Raft, with cluster membership through Serf.
type Node struct {
	svc           *kv.Service
	raft          *consensus.Raft
	membership    *discovery.Membership
	grpcServer    *grpc.Server
	health        *health.Server
	grpcLn        net.Listener
	cmux          cmux.CMux
	meterProvider *metric.MeterProvider
	metricsServer *http.Server
}

// New creates a node from cfg and joins the cluster. Serving starts with
// Listen.
func New(cfg *Config) (_ *Node, err error) {
	host, _, err := net.SplitHostPort(cfg.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("parsing bind address: %w", err)
	}
	rpcAddr := fmt.Sprintf("%s:%d", host, cfg.RPCPort)

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.RPCPort))
	if err != nil {
		return nil, fmt.Errorf("listening on RPC port: %w", err)
	}
	defer func() {
		if err != nil {
			_ = ln.Close()
		}
	}()

	mux := cmux.New(ln)
	raftLn := sharedListener{mux.Match(consensus.Match)}
	grpcLn := mux.Match(cmux.Any())

	store := kv.NewStore()
	raft, err := consensus.New(store, consensus.Config{
		ID:        cfg.NodeName,
		Addr:      rpcAddr,
		Listener:  raftLn,
		DataDir:   cfg.DataDir,
		Bootstrap: cfg.Bootstrap,
	})
	if err != nil {
		return nil, fmt.Errorf("starting raft: %w", err)
	}
	defer func() {
		if err != nil {
			_ = raft.Close()
		}
	}()
	svc := kv.NewService(store, raft, time.Now)

	exp, err := prometheus.New()
	if err != nil {
		return nil, fmt.Errorf("creating prometheus exporter: %w", err)
	}
	meterProvider := metric.NewMeterProvider(metric.WithReader(exp))
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus(kvServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
	grpcServer := server.New(
		svc,
		raft,
		healthSrv,
		log.Logger,
		opentelemetry.ServerOption(
			opentelemetry.Options{
				MetricsOptions: opentelemetry.MetricsOptions{
					MeterProvider: meterProvider,
				},
			}))

	membership, err := discovery.New(raft, discovery.Config{
		NodeName:       cfg.NodeName,
		BindAddr:       cfg.BindAddr,
		RPCAddr:        rpcAddr,
		StartJoinAddrs: cfg.StartJoinAddrs,
	})
	if err != nil {
		return nil, fmt.Errorf("joining cluster: %w", err)
	}

	return &Node{
		svc:           svc,
		raft:          raft,
		membership:    membership,
		grpcServer:    grpcServer,
		health:        healthSrv,
		grpcLn:        grpcLn,
		cmux:          mux,
		meterProvider: meterProvider,
		metricsServer: &http.Server{
			Addr:    fmt.Sprintf(":%d", cfg.MetricsPort),
			Handler: promhttp.Handler(),
		},
	}, nil
}

// Listen serves gRPC, Raft and metrics until ctx is done or a signal is
// received, then shuts the node down.
func (n *Node) Listen(ctx context.Context) error {
	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		log.Info().Str("addr", n.metricsServer.Addr).Msg("metrics server listening...")
		if err := n.metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serving metrics: %w", err)
		}
		return nil
	})

	g.Go(func() error {
		log.Info().Str("addr", n.grpcLn.Addr().String()).Msg("gRPC server listening...")
		if err := n.grpcServer.Serve(n.grpcLn); err != nil {
			return fmt.Errorf("serving gRPC: %w", err)
		}
		return nil
	})

	g.Go(func() error {
		n.svc.RunExpiry(ctx, expireInterval)
		return nil
	})

	g.Go(func() error {
		n.reportReadiness(ctx)
		return nil
	})

	g.Go(func() error {
		n.reconcileMembers(ctx)
		return nil
	})

	g.Go(func() error {
		log.Info().Msg("multiplexer (RAFT, gRPC) listening...")
		if err := n.cmux.Serve(); err != nil && !errors.Is(err, net.ErrClosed) {
			return fmt.Errorf("serving multiplexer: %w", err)
		}
		return nil
	})

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := n.close(shutdownCtx); err != nil {
			log.Error().Err(err).Msg("shutdown error")
		}
	}()

	return g.Wait()
}

// reportReadiness marks the KV service as serving only while Raft knows of a
// leader. The empty service, which liveness checks, stays serving so that a
// leader election does not get every node restarted.
func (n *Node) reportReadiness(ctx context.Context) {
	ticker := time.NewTicker(readinessInterval)
	defer ticker.Stop()
	for {
		status := healthpb.HealthCheckResponse_NOT_SERVING
		if n.raft.HasLeader() {
			status = healthpb.HealthCheckResponse_SERVING
		}
		n.health.SetServingStatus(kvServiceName, status)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (n *Node) reconcileMembers(ctx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.raft.LeadershipChanges():
		case <-ticker.C:
		}
		if !n.raft.IsLeader() {
			continue
		}
		if err := n.membership.Reconcile(); err != nil {
			log.Error().Err(err).Msg("failed to reconcile cluster members")
		}
	}
}

func (n *Node) close(ctx context.Context) error {
	n.health.Shutdown()
	n.drain(ctx)

	var errs []error

	if err := n.raft.TransferLeadership(); err != nil {
		errs = append(errs, fmt.Errorf("transferring leadership: %w", err))
	}

	if err := n.membership.Leave(); err != nil {
		errs = append(errs, fmt.Errorf("leaving cluster: %w", err))
	}

	if err := n.raft.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing raft: %w", err))
	}

	if err := n.metricsServer.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("shutting down metrics server: %w", err))
	}

	if err := n.meterProvider.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("shutting down meter provider: %w", err))
	}

	return errors.Join(errs...)
}

func (n *Node) drain(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, drainTimeout)
	defer cancel()

	stopped := make(chan struct{})
	go func() {
		n.grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-ctx.Done():
		n.grpcServer.Stop()
	}
}

var kvServiceName = api.KV_ServiceDesc.ServiceName

type sharedListener struct {
	net.Listener
}

func (sharedListener) Close() error {
	return nil
}
