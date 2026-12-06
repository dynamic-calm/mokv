package logger

import (
	"bytes"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/rs/zerolog"
)

func TestZerologWriter(t *testing.T) {
	tests := []struct {
		in   string
		want map[string]any
	}{
		{
			in:   "[ERR] memberlist: failed\n",
			want: map[string]any{"level": "error", "message": "[ERR] memberlist: failed"},
		},
		{
			in:   "[ERROR] serf: failed\n",
			want: map[string]any{"level": "error", "message": "[ERROR] serf: failed"},
		},
		{
			in:   "[WARN] serf: slow\n",
			want: map[string]any{"level": "warn", "message": "[WARN] serf: slow"},
		},
		{
			in:   "[DEBUG] memberlist: probe\n",
			want: map[string]any{"level": "debug", "message": "[DEBUG] memberlist: probe"},
		},
		{
			in:   "[INFO] serf: joined\n",
			want: map[string]any{"level": "info", "message": "[INFO] serf: joined"},
		},
		{
			in:   "no prefix\n",
			want: map[string]any{"level": "info", "message": "no prefix"},
		},
	}
	for _, tt := range tests {
		var buf bytes.Buffer
		n, err := NewZerologWriter(zerolog.New(&buf)).Write([]byte(tt.in))
		if err != nil || n != len(tt.in) {
			t.Errorf("Write(%q) = %d, %v, want %d, nil", tt.in, n, err, len(tt.in))
			continue
		}
		got, err := decodeEntry(&buf)
		if err != nil {
			t.Errorf("Write(%q) wrote invalid JSON %q: %v", tt.in, buf.String(), err)
			continue
		}
		if diff := cmp.Diff(tt.want, got); diff != "" {
			t.Errorf("Write(%q) entry diff (-want +got):\n%s", tt.in, diff)
		}
	}
}
