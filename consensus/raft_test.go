package consensus_test

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-calm/mokv/consensus"
	"github.com/dynamic-calm/mokv/kv"
	"github.com/google/go-cmp/cmp"
)

type testNode struct {
	*consensus.Raft
	store *kv.Store
	addr  string
}

func newNode(t *testing.T, id string, bootstrap bool) *testNode {
	t.Helper()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("Setup: net.Listen() for %s: %v", id, err)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
	store := kv.NewStore()
	node, err := consensus.New(store, consensus.Config{
		ID:        id,
		Addr:      addr,
		Listener:  ln,
		DataDir:   t.TempDir(),
		Bootstrap: bootstrap,
	})
	if err != nil {
		t.Fatalf("Setup: consensus.New() for %s: %v", id, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return &testNode{Raft: node, store: store, addr: addr}
}

func TestReplication(t *testing.T) {
	t.Parallel()

	node1 := newNode(t, "node-1", true)
	node2 := newNode(t, "node-2", false)

	if err := node1.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("node1.WaitForLeader() = %v, want nil", err)
	}
	if err := node1.Join("node-2", node2.addr); err != nil {
		t.Fatalf("node1.Join(%q) = %v, want nil", "node-2", err)
	}

	if err := node1.Propose(t.Context(), kv.Set{Key: "test-key", Value: []byte("test-value")}); err != nil {
		t.Fatalf("node1.Propose() = %v, want nil", err)
	}
	waitForValue(t, node2.store, "test-key", "test-value")

	servers, err := node1.Servers()
	if err != nil {
		t.Fatalf("node1.Servers() = %v, want nil", err)
	}
	if len(servers) != 2 {
		t.Fatalf("len(node1.Servers()) = %d, want 2", len(servers))
	}
	if !servers[0].IsLeader {
		t.Errorf("servers[0].IsLeader = false, want true")
	}
	if servers[1].IsLeader {
		t.Errorf("servers[1].IsLeader = true, want false")
	}

	if err := node1.Leave("node-2"); err != nil {
		t.Fatalf("node1.Leave(%q) = %v, want nil", "node-2", err)
	}
	waitFor(t, "node-2 to leave", func() bool {
		servers, err := node1.Servers()
		return err == nil && len(servers) == 1
	})

	node3 := newNode(t, "node-3", false)
	if err := node1.Join("node-3", node3.addr); err != nil {
		t.Fatalf("node1.Join(%q) = %v, want nil", "node-3", err)
	}
	if err := node1.Propose(t.Context(), kv.Set{Key: "test-key2", Value: []byte("test-value2")}); err != nil {
		t.Fatalf("node1.Propose() = %v, want nil", err)
	}
	waitForValue(t, node3.store, "test-key2", "test-value2")

	err = node1.Propose(t.Context(), kv.Set{
		Key:       "ttl-key",
		Value:     []byte("ttl-value"),
		ExpiresAt: time.Now().Add(-time.Second),
	})
	if err != nil {
		t.Fatalf("node1.Propose() = %v, want nil", err)
	}
	waitFor(t, "ttl-key to replicate", func() bool { return hasKey(node3.store, "ttl-key") })
	svc := kv.NewService(node1.store, node1, time.Now)
	waitFor(t, "ttl-key to expire", func() bool {
		if err := svc.Expire(t.Context()); err != nil {
			t.Fatalf("Expire() = %v, want nil", err)
		}
		return !hasKey(node1.store, "ttl-key") && !hasKey(node3.store, "ttl-key")
	})

	if err := node3.Propose(t.Context(), kv.Delete{Key: "test-key2"}); !errors.Is(err, kv.ErrNotLeader) {
		t.Errorf("node3.Propose() = %v, want %v", err, kv.ErrNotLeader)
	}
	if err := node3.Join("node-4", "127.0.0.1:1"); !errors.Is(err, kv.ErrNotLeader) {
		t.Errorf("node3.Join() = %v, want %v", err, kv.ErrNotLeader)
	}

	if value, err := node2.store.Get("test-key2", time.Now()); err == nil {
		t.Errorf("node2 Get(%q) = %q, nil, want error", "test-key2", value)
	}
}

func TestNotLeaderNamesLeader(t *testing.T) {
	t.Parallel()

	leader := newNode(t, "node-1", true)
	if err := leader.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("Setup: WaitForLeader(): %v", err)
	}
	follower := newNode(t, "node-2", false)
	if err := leader.Join("node-2", follower.addr); err != nil {
		t.Fatalf("Setup: Join(%q): %v", "node-2", err)
	}
	if err := follower.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("Setup: follower WaitForLeader(): %v", err)
	}

	err := follower.Propose(t.Context(), kv.Delete{Key: "key"})
	if !errors.Is(err, kv.ErrNotLeader) {
		t.Fatalf("follower Propose() = %v, want %v", err, kv.ErrNotLeader)
	}
	if !strings.Contains(err.Error(), leader.addr) {
		t.Errorf("follower Propose() = %q, want it to name the leader at %q", err, leader.addr)
	}
}

func TestHasLeader(t *testing.T) {
	t.Parallel()

	leader := newNode(t, "node-1", true)
	if err := leader.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("Setup: WaitForLeader(): %v", err)
	}
	follower := newNode(t, "node-2", false)
	if err := leader.Join("node-2", follower.addr); err != nil {
		t.Fatalf("Setup: Join(%q): %v", "node-2", err)
	}
	alone := newNode(t, "node-3", false)

	waitFor(t, "the follower to see the leader", follower.HasLeader)
	if !leader.HasLeader() {
		t.Errorf("leader HasLeader() = false, want true")
	}
	if alone.HasLeader() {
		t.Errorf("HasLeader() on a node outside any cluster = true, want false")
	}
}

func TestJoinAndLeave(t *testing.T) {
	t.Parallel()

	leader := newNode(t, "node-1", true)
	if err := leader.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("Setup: WaitForLeader(): %v", err)
	}
	follower := newNode(t, "node-2", false)

	for range 2 {
		if err := leader.Join("node-2", follower.addr); err != nil {
			t.Fatalf("Join(%q) = %v, want nil", "node-2", err)
		}
	}
	assertServers(t, leader, "node-1", "node-2")

	if err := follower.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("follower WaitForLeader() = %v, want nil", err)
	}
	if err := follower.Join("node-3", "127.0.0.1:1"); !errors.Is(err, kv.ErrNotLeader) {
		t.Errorf("follower Join() = %v, want %v", err, kv.ErrNotLeader)
	}
	if err := follower.Leave("node-1"); !errors.Is(err, kv.ErrNotLeader) {
		t.Errorf("follower Leave() = %v, want %v", err, kv.ErrNotLeader)
	}

	for range 2 {
		if err := leader.Leave("node-2"); err != nil {
			t.Fatalf("Leave(%q) = %v, want nil", "node-2", err)
		}
	}
	assertServers(t, leader, "node-1")
}

func TestTransferLeadership(t *testing.T) {
	t.Parallel()

	alone := newNode(t, "node-1", true)
	if err := alone.WaitForLeader(5 * time.Second); err != nil {
		t.Fatalf("Setup: WaitForLeader(): %v", err)
	}
	if err := alone.TransferLeadership(); err != nil {
		t.Errorf("TransferLeadership() with no other voter = %v, want nil", err)
	}
	if !alone.IsLeader() {
		t.Errorf("IsLeader() after TransferLeadership() with no other voter = false, want true")
	}

	follower := newNode(t, "node-2", false)
	if err := alone.Join("node-2", follower.addr); err != nil {
		t.Fatalf("Setup: Join(%q): %v", "node-2", err)
	}
	waitFor(t, "the follower to see the leader", follower.HasLeader)
	if err := follower.TransferLeadership(); err != nil {
		t.Errorf("follower TransferLeadership() = %v, want nil", err)
	}

	if err := alone.TransferLeadership(); err != nil {
		t.Fatalf("TransferLeadership() = %v, want nil", err)
	}
	waitFor(t, "the follower to lead", follower.IsLeader)
}

func TestClose(t *testing.T) {
	t.Parallel()

	t.Run("SingleNode", func(t *testing.T) {
		t.Parallel()
		node := newNode(t, "node-1", true)
		if err := node.WaitForLeader(5 * time.Second); err != nil {
			t.Fatalf("node.WaitForLeader() = %v, want nil", err)
		}
		if err := node.Close(); err != nil {
			t.Errorf("node.Close() = %v, want nil", err)
		}
	})

	t.Run("LeaderHandsOver", func(t *testing.T) {
		t.Parallel()
		node1 := newNode(t, "node-1", true)
		if err := node1.WaitForLeader(5 * time.Second); err != nil {
			t.Fatalf("node1.WaitForLeader() = %v, want nil", err)
		}
		var followers []*testNode
		for _, id := range []string{"node-2", "node-3"} {
			n := newNode(t, id, false)
			if err := node1.Join(id, n.addr); err != nil {
				t.Fatalf("node1.Join(%q) = %v, want nil", id, err)
			}
			followers = append(followers, n)
		}
		waitFor(t, "followers to join", func() bool {
			servers, err := followers[1].Servers()
			return err == nil && len(servers) == 3
		})
		if err := node1.Close(); err != nil {
			t.Fatalf("node1.Close() = %v, want nil", err)
		}
		waitFor(t, "a follower to lead", func() bool {
			return followers[0].IsLeader() || followers[1].IsLeader()
		})
	})
}

func assertServers(t *testing.T, n *testNode, want ...string) {
	t.Helper()
	servers, err := n.Servers()
	if err != nil {
		t.Fatalf("Servers() = %v, want nil", err)
	}
	var got []string
	for _, s := range servers {
		got = append(got, s.ID)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("Servers() IDs mismatch (-want +got):\n%s", diff)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitForValue(t *testing.T, st *kv.Store, key, want string) {
	t.Helper()
	waitFor(t, key+" to replicate", func() bool {
		got, err := st.Get(key, time.Now())
		return err == nil && string(got) == want
	})
}

func hasKey(st *kv.Store, key string) bool {
	for e := range st.All() {
		if e.Key == key {
			return true
		}
	}
	return false
}
