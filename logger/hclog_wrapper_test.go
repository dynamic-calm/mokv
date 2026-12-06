// Taken from https://github.com/psapezhka/hclog-zerolog/blob/main/wrapper_test.go
package logger

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/hashicorp/go-hclog"
	"github.com/rs/zerolog"
)

func decodeEntry(buf *bytes.Buffer) (map[string]any, error) {
	var entry map[string]any
	err := json.Unmarshal(buf.Bytes(), &entry)
	return entry, err
}

func TestNew(t *testing.T) {
	tests := []struct {
		name          string
		logger        *Logger
		wantNameField string
	}{
		{
			name:          "Default",
			logger:        NewHCLogWrapper(zerolog.New(&bytes.Buffer{})),
			wantNameField: DefaultNameField,
		},
		{
			name:          "CustomNameField",
			logger:        NewWithCustomNameField(zerolog.New(&bytes.Buffer{}), "custom_name"),
			wantNameField: "custom_name",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.logger.nameField; got != tt.wantNameField {
				t.Errorf("nameField = %q, want %q", got, tt.wantNameField)
			}
			if got := tt.logger.Name(); got != "" {
				t.Errorf("Name() = %q, want empty", got)
			}
		})
	}
}

func TestLog(t *testing.T) {
	tests := []struct {
		level hclog.Level
		want  map[string]any
	}{
		{
			level: hclog.Trace,
			want:  map[string]any{"level": "trace", "message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.Debug,
			want:  map[string]any{"level": "debug", "message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.Info,
			want:  map[string]any{"level": "info", "message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.Warn,
			want:  map[string]any{"level": "warn", "message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.Error,
			want:  map[string]any{"level": "error", "message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.NoLevel,
			want:  map[string]any{"message": "msg", "hclog_name": "", "key": "value"},
		},
		{
			level: hclog.Level(999),
			want:  map[string]any{"level": "error", "message": "Unknown log level: unknown", "hclog_name": ""},
		},
	}
	for _, tt := range tests {
		t.Run(tt.level.String(), func(t *testing.T) {
			var buf bytes.Buffer
			NewHCLogWrapper(zerolog.New(&buf)).Log(tt.level, "msg", "key", "value")

			got, err := decodeEntry(&buf)
			if err != nil {
				t.Fatalf("Log(%v) wrote invalid JSON %q: %v", tt.level, buf.String(), err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Log(%v) entry diff (-want +got):\n%s", tt.level, diff)
			}
		})
	}
}

func TestLevelMethods(t *testing.T) {
	tests := []struct {
		name      string
		log       func(l *Logger, msg string, args ...any)
		wantLevel string
	}{
		{name: "Trace", log: (*Logger).Trace, wantLevel: "trace"},
		{name: "Debug", log: (*Logger).Debug, wantLevel: "debug"},
		{name: "Info", log: (*Logger).Info, wantLevel: "info"},
		{name: "Warn", log: (*Logger).Warn, wantLevel: "warn"},
		{name: "Error", log: (*Logger).Error, wantLevel: "error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			tt.log(NewHCLogWrapper(zerolog.New(&buf)), "msg", "key", "value")

			got, err := decodeEntry(&buf)
			if err != nil {
				t.Fatalf("%s() wrote invalid JSON %q: %v", tt.name, buf.String(), err)
			}
			want := map[string]any{"level": tt.wantLevel, "message": "msg", "hclog_name": "", "key": "value"}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("%s() entry diff (-want +got):\n%s", tt.name, diff)
			}
		})
	}
}

func TestIsLevel(t *testing.T) {
	tests := []struct {
		name  string
		is    func(l *Logger) bool
		level zerolog.Level
		want  bool
	}{
		{name: "IsTrace", is: (*Logger).IsTrace, level: zerolog.TraceLevel, want: true},
		{name: "IsTrace", is: (*Logger).IsTrace, level: zerolog.DebugLevel, want: false},
		{name: "IsDebug", is: (*Logger).IsDebug, level: zerolog.TraceLevel, want: true},
		{name: "IsDebug", is: (*Logger).IsDebug, level: zerolog.DebugLevel, want: true},
		{name: "IsDebug", is: (*Logger).IsDebug, level: zerolog.InfoLevel, want: false},
		{name: "IsInfo", is: (*Logger).IsInfo, level: zerolog.DebugLevel, want: true},
		{name: "IsInfo", is: (*Logger).IsInfo, level: zerolog.InfoLevel, want: true},
		{name: "IsInfo", is: (*Logger).IsInfo, level: zerolog.WarnLevel, want: false},
		{name: "IsWarn", is: (*Logger).IsWarn, level: zerolog.InfoLevel, want: true},
		{name: "IsWarn", is: (*Logger).IsWarn, level: zerolog.WarnLevel, want: true},
		{name: "IsWarn", is: (*Logger).IsWarn, level: zerolog.ErrorLevel, want: false},
		{name: "IsError", is: (*Logger).IsError, level: zerolog.WarnLevel, want: true},
		{name: "IsError", is: (*Logger).IsError, level: zerolog.ErrorLevel, want: true},
		{name: "IsError", is: (*Logger).IsError, level: zerolog.Disabled, want: false},
	}
	for _, tt := range tests {
		l := NewHCLogWrapper(zerolog.New(&bytes.Buffer{}).Level(tt.level))
		if got := tt.is(l); got != tt.want {
			t.Errorf("%s() at level %v = %t, want %t", tt.name, tt.level, got, tt.want)
		}
	}
}

func TestIsLevelGlobal(t *testing.T) {
	prev := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.WarnLevel)
	t.Cleanup(func() { zerolog.SetGlobalLevel(prev) })

	l := NewHCLogWrapper(zerolog.New(&bytes.Buffer{}).Level(zerolog.DebugLevel))
	if l.IsInfo() {
		t.Errorf("IsInfo() at level debug and global level warn = true, want false")
	}
	if !l.IsWarn() {
		t.Errorf("IsWarn() at level debug and global level warn = false, want true")
	}
}

func TestImpliedArgs(t *testing.T) {
	if got := NewHCLogWrapper(zerolog.New(&bytes.Buffer{})).ImpliedArgs(); got != nil {
		t.Errorf("ImpliedArgs() = %v, want nil", got)
	}
}

func TestWith(t *testing.T) {
	var buf bytes.Buffer
	NewHCLogWrapper(zerolog.New(&buf)).With("key", "value").Info("msg")

	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("With().Info() wrote invalid JSON %q: %v", buf.String(), err)
	}
	want := map[string]any{"level": "info", "message": "msg", "hclog_name": "", "key": "value"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("With(%q, %q).Info() entry diff (-want +got):\n%s", "key", "value", diff)
	}
}

func TestNamed(t *testing.T) {
	named := NewHCLogWrapper(zerolog.New(&bytes.Buffer{})).Named("test")
	if got, want := named.Name(), "test"; got != want {
		t.Errorf("Named(%q).Name() = %q, want %q", "test", got, want)
	}
	if got, want := named.Named("nested").Name(), "test.nested"; got != want {
		t.Errorf("Named(%q).Named(%q).Name() = %q, want %q", "test", "nested", got, want)
	}
}

func TestResetNamed(t *testing.T) {
	var buf bytes.Buffer
	reset := NewHCLogWrapper(zerolog.New(&buf)).Named("test").ResetNamed("reset")
	if got, want := reset.Name(), "reset"; got != want {
		t.Errorf("ResetNamed(%q).Name() = %q, want %q", "reset", got, want)
	}

	reset.Info("msg")
	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("ResetNamed().Info() wrote invalid JSON %q: %v", buf.String(), err)
	}
	if got, want := got[DefaultNameField], "reset"; got != want {
		t.Errorf("ResetNamed(%q).Info() field %q = %v, want %q", "reset", DefaultNameField, got, want)
	}
}

func TestSetLevel(t *testing.T) {
	tests := []struct {
		level hclog.Level
		want  zerolog.Level
	}{
		{level: hclog.Trace, want: zerolog.TraceLevel},
		{level: hclog.Debug, want: zerolog.DebugLevel},
		{level: hclog.Info, want: zerolog.InfoLevel},
		{level: hclog.Warn, want: zerolog.WarnLevel},
		{level: hclog.Error, want: zerolog.ErrorLevel},
		{level: hclog.Off, want: zerolog.Disabled},
		{level: hclog.NoLevel, want: zerolog.NoLevel},
	}
	for _, tt := range tests {
		l := NewHCLogWrapper(zerolog.New(&bytes.Buffer{}))
		l.SetLevel(tt.level)
		if got := l.logger.GetLevel(); got != tt.want {
			t.Errorf("SetLevel(%v) left level %v, want %v", tt.level, got, tt.want)
		}
	}
}

func TestSetLevelUnknown(t *testing.T) {
	var buf bytes.Buffer
	NewHCLogWrapper(zerolog.New(&buf)).SetLevel(hclog.Level(999))

	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("SetLevel(999) wrote invalid JSON %q: %v", buf.String(), err)
	}
	want := map[string]any{"level": "error", "message": "Unknown log level: unknown", "hclog_name": ""}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("SetLevel(999) entry diff (-want +got):\n%s", diff)
	}
}

func TestGetLevel(t *testing.T) {
	tests := []struct {
		level zerolog.Level
		want  hclog.Level
	}{
		{level: zerolog.TraceLevel, want: hclog.Trace},
		{level: zerolog.DebugLevel, want: hclog.Debug},
		{level: zerolog.InfoLevel, want: hclog.Info},
		{level: zerolog.WarnLevel, want: hclog.Warn},
		{level: zerolog.ErrorLevel, want: hclog.Error},
		{level: zerolog.FatalLevel, want: hclog.Error},
		{level: zerolog.PanicLevel, want: hclog.Error},
		{level: zerolog.Disabled, want: hclog.Off},
		{level: zerolog.NoLevel, want: hclog.NoLevel},
	}
	for _, tt := range tests {
		l := NewHCLogWrapper(zerolog.New(&bytes.Buffer{}).Level(tt.level))
		if got := l.GetLevel(); got != tt.want {
			t.Errorf("GetLevel() at level %v = %v, want %v", tt.level, got, tt.want)
		}
	}
}

func TestGetLevelUnknown(t *testing.T) {
	var buf bytes.Buffer
	l := NewHCLogWrapper(zerolog.New(&buf).Level(zerolog.Level(-2)))

	if got, want := l.GetLevel(), hclog.NoLevel; got != want {
		t.Errorf("GetLevel() at level -2 = %v, want %v", got, want)
	}
	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("GetLevel() wrote invalid JSON %q: %v", buf.String(), err)
	}
	want := map[string]any{"level": "error", "message": "Unknown log level: -2", "hclog_name": ""}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("GetLevel() at level -2 entry diff (-want +got):\n%s", diff)
	}
}

func TestStandardLogger(t *testing.T) {
	var buf bytes.Buffer
	NewHCLogWrapper(zerolog.New(&buf)).StandardLogger(nil).Println("msg")

	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("StandardLogger().Println() wrote invalid JSON %q: %v", buf.String(), err)
	}
	if got, want := got["message"], "msg"; got != want {
		t.Errorf("StandardLogger().Println(%q) message = %v, want %q", "msg", got, want)
	}
}

func TestStandardWriter(t *testing.T) {
	var buf bytes.Buffer
	if _, err := NewHCLogWrapper(zerolog.New(&buf)).StandardWriter(nil).Write([]byte("msg\n")); err != nil {
		t.Fatalf("StandardWriter().Write(%q) error = %v", "msg\n", err)
	}

	got, err := decodeEntry(&buf)
	if err != nil {
		t.Fatalf("StandardWriter().Write() wrote invalid JSON %q: %v", buf.String(), err)
	}
	if got, want := got["message"], "msg"; got != want {
		t.Errorf("StandardWriter().Write(%q) message = %v, want %q", "msg\n", got, want)
	}
}
