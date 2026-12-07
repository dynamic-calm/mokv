package discovery_test

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/serf/serf"

	"github.com/dynamic-calm/mokv/discovery"
)

type testHandler struct {
	joins  chan map[string]string
	leaves chan string
}

func (h *testHandler) Join(name, id string) error {
	if h.joins != nil {
		h.joins <- map[string]string{
			"name": name,
			"id":   id,
		}
	}
	return nil
}

func (h *testHandler) Leave(id string) error {
	if h.leaves != nil {
		h.leaves <- id
	}
	return nil
}

func setupMember(t *testing.T, members []*discovery.Membership) ([]*discovery.Membership, *testHandler) {
	t.Helper()
	id := len(members)
	cfg := discovery.Config{
		NodeName: strconv.Itoa(id),
		BindAddr: "127.0.0.1:0",
		RPCAddr:  "127.0.0.1:0",
	}

	h := &testHandler{}
	if len(members) == 0 {
		h.joins = make(chan map[string]string, 3)
		h.leaves = make(chan string, 3)
	} else {
		cfg.StartJoinAddrs = []string{seedAddr(t, members[0])}
	}

	m, err := discovery.New(h, cfg)
	if err != nil {
		t.Fatalf("Setup: discovery.New(%+v): %v", cfg, err)
	}
	t.Cleanup(func() { _ = m.Leave() })
	return append(members, m), h
}

func seedAddr(t *testing.T, seed *discovery.Membership) string {
	t.Helper()
	for _, m := range seed.Members() {
		if m.Name == "0" {
			return net.JoinHostPort(m.Addr.String(), strconv.Itoa(int(m.Port)))
		}
	}
	t.Fatalf("Setup: seed member %q not found in %v", "0", seed.Members())
	return ""
}

func TestMembership(t *testing.T) {
	members, handler := setupMember(t, nil)
	members, _ = setupMember(t, members)
	members, _ = setupMember(t, members)

	for range 2 {
		select {
		case <-handler.joins:
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting for joins")
		}
	}

	if got := len(members[0].Members()); got != 3 {
		t.Fatalf("len(Members()) = %d, want 3", got)
	}

	if err := members[2].Leave(); err != nil {
		t.Fatalf("Leave() = %v, want nil", err)
	}

	select {
	case leave := <-handler.leaves:
		if leave != "2" {
			t.Errorf("Leave() handled %q, want %q", leave, "2")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for leave")
	}
}

func TestReconcile(t *testing.T) {
	members, handler := setupMember(t, nil)
	members, _ = setupMember(t, members)
	waitForJoin(t, handler, "1")

	if err := members[0].Reconcile(); err != nil {
		t.Fatalf("Reconcile() = %v, want nil", err)
	}
	waitForJoin(t, handler, "1")

	if err := members[1].Leave(); err != nil {
		t.Fatalf("Leave() = %v, want nil", err)
	}
	waitForLeave(t, handler, "1")

	if err := members[0].Reconcile(); err != nil {
		t.Fatalf("Reconcile() after member left = %v, want nil", err)
	}
	waitForLeave(t, handler, "1")
	select {
	case join := <-handler.joins:
		t.Errorf("Reconcile() after member left reported join %v, want none", join)
	default:
	}
}

func waitForJoin(t *testing.T, h *testHandler, name string) {
	t.Helper()
	select {
	case join := <-h.joins:
		if join["name"] != name {
			t.Fatalf("Join() handled %q, want %q", join["name"], name)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timeout waiting for join of %q", name)
	}
}

func waitForLeave(t *testing.T, h *testHandler, name string) {
	t.Helper()
	select {
	case leave := <-h.leaves:
		if leave != name {
			t.Fatalf("Leave() handled %q, want %q", leave, name)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for leave of %q", name)
	}
}

func TestRetryJoin(t *testing.T) {
	selfAddr, seedAddr := freeAddr(t), freeAddr(t)
	m, err := discovery.New(&testHandler{}, discovery.Config{
		NodeName:       "1",
		BindAddr:       selfAddr,
		RPCAddr:        "127.0.0.1:0",
		StartJoinAddrs: []string{selfAddr, seedAddr},
	})
	if err != nil {
		t.Fatalf("discovery.New() with no seed running = %v, want nil", err)
	}
	t.Cleanup(func() { _ = m.Leave() })

	h := &testHandler{joins: make(chan map[string]string, 1)}
	seed, err := discovery.New(h, discovery.Config{NodeName: "0", BindAddr: seedAddr, RPCAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Setup: discovery.New() for seed: %v", err)
	}
	t.Cleanup(func() { _ = seed.Leave() })

	waitForJoin(t, h, "1")
	deadline := time.Now().Add(5 * time.Second)
	for aliveMembers(m) != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("alive members after retrying join = %d, want 2", aliveMembers(m))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestLeaveRightAfterJoin(t *testing.T) {
	members, handler := setupMember(t, nil)
	members, _ = setupMember(t, members)

	if err := members[1].Leave(); err != nil {
		t.Fatalf("Leave() = %v, want nil", err)
	}
	waitForLeave(t, handler, "1")
}

func aliveMembers(m *discovery.Membership) int {
	n := 0
	for _, member := range m.Members() {
		if member.Status == serf.StatusAlive {
			n++
		}
	}
	return n
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Setup: net.Listen(): %v", err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}
