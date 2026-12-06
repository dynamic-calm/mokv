package consensus

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/dynamic-calm/mokv/kv"
	"github.com/google/go-cmp/cmp"
	"github.com/hashicorp/raft"
)

type testSink struct {
	bytes.Buffer
}

var _ raft.SnapshotSink = (*testSink)(nil)

func (s *testSink) ID() string    { return "test" }
func (s *testSink) Cancel() error { return nil }
func (s *testSink) Close() error  { return nil }

func TestSnapshotRestore(t *testing.T) {
	expiresAt := time.Unix(0, time.Now().Add(time.Hour).UnixNano())
	expiredAt := time.Unix(0, time.Now().Add(-time.Hour).UnixNano())
	want := map[string]kv.Entry{
		"expiring": {Key: "expiring", Value: []byte("a"), ExpiresAt: expiresAt},
		"expired":  {Key: "expired", Value: []byte("b"), ExpiresAt: expiredAt},
		"forever":  {Key: "forever", Value: []byte("c")},
	}

	src := kv.NewStore()
	for _, e := range want {
		if err := src.Apply(kv.Set(e)); err != nil {
			t.Fatalf("Setup: Apply(): %v", err)
		}
	}

	snap, err := (&fsm{store: src}).Snapshot()
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	var sink testSink
	if err := snap.Persist(&sink); err != nil {
		t.Fatalf("Persist() error = %v", err)
	}

	dst := kv.NewStore()
	if err := dst.Apply(kv.Set{Key: "stale", Value: []byte("stale")}); err != nil {
		t.Fatalf("Setup: Apply(): %v", err)
	}
	if err := (&fsm{store: dst}).Restore(io.NopCloser(&sink)); err != nil {
		t.Fatalf("Restore() error = %v", err)
	}

	got := make(map[string]kv.Entry)
	for e := range dst.All() {
		got[e.Key] = e
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("Restore(Snapshot()) returned diff (-want +got):\n%s", diff)
	}
}
