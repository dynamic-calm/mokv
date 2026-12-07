package server_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dynamic-calm/mokv/api"
	"github.com/dynamic-calm/mokv/kv"
	"github.com/dynamic-calm/mokv/kv/kvtest"
	"github.com/dynamic-calm/mokv/server"
	"github.com/google/go-cmp/cmp"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

type cluster struct{}

func (cluster) Servers() ([]kv.Server, error) { return nil, nil }

func mustStartServer(t *testing.T, r *kvtest.Replicator) (api.KVClient, *grpc.Server) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Setup: net.Listen(): %v", err)
	}
	srv := server.New(kv.NewService(r.Store, r, time.Now), cluster{}, health.NewServer(), log.Logger)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Setup: grpc.NewClient(): %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return api.NewKVClient(conn), srv
}

func newReplicator() *kvtest.Replicator {
	return &kvtest.Replicator{Store: kv.NewStore()}
}

func TestAPI(t *testing.T) {
	t.Parallel()

	client, _ := mustStartServer(t, newReplicator())
	ctx := t.Context()

	t.Run("SetAndGet", func(t *testing.T) {
		want := []byte("value")
		res, err := client.Set(ctx, &api.SetRequest{Key: "key", Value: want, Ttl: durationpb.New(time.Minute)})
		if err != nil {
			t.Fatalf("Set(%q) error = %v", "key", err)
		}
		if !res.Ok {
			t.Errorf("Set(%q).Ok = false, want true", "key")
		}

		got, err := client.Get(ctx, &api.GetRequest{Key: "key"})
		if err != nil {
			t.Fatalf("Get(%q) error = %v", "key", err)
		}
		if !bytes.Equal(got.Value, want) {
			t.Errorf("Get(%q) = %q, want %q", "key", got.Value, want)
		}
	})

	t.Run("GetMissingKey", func(t *testing.T) {
		_, err := client.Get(ctx, &api.GetRequest{Key: "missing"})
		if got, want := status.Code(err), codes.NotFound; got != want {
			t.Errorf("Get(%q) code = %v, want %v (error: %v)", "missing", got, want, err)
		}
	})

	t.Run("SetMissingTTL", func(t *testing.T) {
		_, err := client.Set(ctx, &api.SetRequest{Key: "key", Value: []byte("value")})
		if got, want := status.Code(err), codes.InvalidArgument; got != want {
			t.Errorf("Set(%q) without ttl code = %v, want %v (error: %v)", "key", got, want, err)
		}
	})

	t.Run("SetNonPositiveTTL", func(t *testing.T) {
		for _, ttl := range []time.Duration{0, -time.Second} {
			_, err := client.Set(ctx, &api.SetRequest{Key: "key", Value: []byte("value"), Ttl: durationpb.New(ttl)})
			if got, want := status.Code(err), codes.InvalidArgument; got != want {
				t.Errorf("Set(%q, ttl=%v) code = %v, want %v (error: %v)", "key", ttl, got, want, err)
			}
		}
	})
}

func TestWriteOnFollower(t *testing.T) {
	t.Parallel()

	r := newReplicator()
	r.Follower = true
	client, _ := mustStartServer(t, r)

	_, err := client.Set(t.Context(), &api.SetRequest{Key: "key", Ttl: durationpb.New(time.Minute)})
	if got, want := status.Code(err), codes.Unavailable; got != want {
		t.Errorf("Set(%q) on follower code = %v, want %v (error: %v)", "key", got, want, err)
	}
	_, err = client.Delete(t.Context(), &api.DeleteRequest{Key: "key"})
	if got, want := status.Code(err), codes.Unavailable; got != want {
		t.Errorf("Delete(%q) on follower code = %v, want %v (error: %v)", "key", got, want, err)
	}
}

func TestList(t *testing.T) {
	t.Parallel()

	client, _ := mustStartServer(t, newReplicator())
	ctx := t.Context()

	want := map[string][]byte{
		"key1": []byte("value1"),
		"key2": []byte("value2"),
		"key3": []byte("value3"),
	}
	for k, v := range want {
		if _, err := client.Set(ctx, &api.SetRequest{Key: k, Value: v, Ttl: durationpb.New(time.Minute)}); err != nil {
			t.Fatalf("Setup: Set(%q): %v", k, err)
		}
	}

	stream, err := client.List(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	got := make(map[string][]byte)
	for {
		res, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("List() stream.Recv() error = %v", err)
		}
		got[res.Key] = res.Value
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("List() returned diff (-want +got):\n%s", diff)
	}
}

func TestListErrors(t *testing.T) {
	t.Parallel()

	t.Run("ContextCanceled", func(t *testing.T) {
		client, _ := mustStartServer(t, newReplicator())
		req := &api.SetRequest{Key: "key", Value: []byte("value"), Ttl: durationpb.New(time.Minute)}
		if _, err := client.Set(t.Context(), req); err != nil {
			t.Fatalf("Setup: Set(%q): %v", "key", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		stream, err := client.List(ctx, &emptypb.Empty{})
		if err != nil {
			t.Fatalf("List() error = %v", err)
		}
		cancel()

		_, err = stream.Recv()
		if got, want := status.Code(err), codes.Canceled; got != want {
			t.Errorf("List() stream.Recv() after cancel code = %v, want %v (error: %v)", got, want, err)
		}
	})

	t.Run("ServerStopped", func(t *testing.T) {
		client, srv := mustStartServer(t, newReplicator())
		stream, err := client.List(t.Context(), &emptypb.Empty{})
		if err != nil {
			t.Fatalf("List() error = %v", err)
		}
		srv.Stop()

		for {
			_, err := stream.Recv()
			if err == nil {
				continue
			}
			if code := status.Code(err); code != codes.Unavailable && !errors.Is(err, io.EOF) {
				t.Errorf("List() stream.Recv() after Stop() code = %v, want %v or EOF (error: %v)", code, codes.Unavailable, err)
			}
			break
		}
	})
}

func TestConcurrentSetAndGet(t *testing.T) {
	t.Parallel()

	client, _ := mustStartServer(t, newReplicator())
	ctx := t.Context()

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			key := "key" + strconv.Itoa(i)
			want := []byte(strconv.Itoa(i))
			if _, err := client.Set(ctx, &api.SetRequest{Key: key, Value: want, Ttl: durationpb.New(time.Minute)}); err != nil {
				t.Errorf("Set(%q) error = %v", key, err)
				return
			}
			got, err := client.Get(ctx, &api.GetRequest{Key: key})
			if err != nil {
				t.Errorf("Get(%q) error = %v", key, err)
				return
			}
			if !bytes.Equal(got.Value, want) {
				t.Errorf("Get(%q) = %q, want %q", key, got.Value, want)
			}
		})
	}
	wg.Wait()
}
