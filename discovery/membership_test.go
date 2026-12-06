package discovery_test

import (
	"net"
	"strconv"
	"testing"
	"time"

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
