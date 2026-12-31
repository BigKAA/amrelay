// Tests for the klog bridge: the record parsing (severity header, records
// without a header, "] " inside the message, multi-line records), the
// severity mapping onto slog with component=klog, and the repeat rate
// limit that keeps a persistent client-go failure from flooding the log.
package coordination

import (
	"context"
	"log/slog"
	"sync"
	"testing"
)

// bufferHandler collects slog records for the bridge tests.
type bufferHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *bufferHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *bufferHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *bufferHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *bufferHandler) WithGroup(string) slog.Handler { return h }

func (h *bufferHandler) collected() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]slog.Record(nil), h.records...)
}

// attrOf returns the value of the named attribute of a record, if present.
func attrOf(t *testing.T, r slog.Record, name string) (slog.Value, bool) {
	t.Helper()
	var found slog.Value
	var hit bool
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == name {
			found, hit = a.Value, true
			return false
		}
		return true
	})
	return found, hit
}

// klogRecord renders one klog text record with the given severity and
// message, the way klog writes it: header, then the message.
func klogRecord(level byte, message string) string {
	return string(level) + "1231 10:00:00.000000   1 leaderelection.go:428] " + message
}

func TestParseKlogRecord(t *testing.T) {
	cases := []struct {
		name    string
		line    string
		level   byte
		message string
		ok      bool
	}{
		{
			name:    "info header",
			line:    klogRecord('I', "successfully acquired lease amrelay-x"),
			level:   'I',
			message: "successfully acquired lease amrelay-x",
			ok:      true,
		},
		{
			name:    "warning header",
			line:    klogRecord('W', "watch closed"),
			level:   'W',
			message: "watch closed",
			ok:      true,
		},
		{
			name:    "error header",
			line:    klogRecord('E', "Failed to update lock: leases.coordination.k8s.io is forbidden"),
			level:   'E',
			message: "Failed to update lock: leases.coordination.k8s.io is forbidden",
			ok:      true,
		},
		{
			name:    "fatal header passes through unparsed severity",
			line:    klogRecord('F', "fatal problem"),
			level:   'F',
			message: "fatal problem",
			ok:      true,
		},
		{
			name:    "line without a header",
			line:    "goroutine 1 [running]:",
			level:   0,
			message: "goroutine 1 [running]:",
			ok:      false,
		},
		{
			name:    "severity-shaped line without the header separator",
			line:    "I1231 10:00:00.000000   1 file.go:1 no separator here",
			level:   0,
			message: "I1231 10:00:00.000000   1 file.go:1 no separator here",
			ok:      false,
		},
		{
			name:    "] inside the message stays in the message",
			line:    klogRecord('E', "first ] second"),
			level:   'E',
			message: "first ] second",
			ok:      true,
		},
		{
			name:    "multi-line record keeps the continuation lines",
			line:    klogRecord('E', "panic: boom\ngoroutine 1 [running]:\nmain.main()"),
			level:   'E',
			message: "panic: boom\ngoroutine 1 [running]:\nmain.main()",
			ok:      true,
		},
		{
			name:    "empty line",
			line:    "",
			level:   0,
			message: "",
			ok:      false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			level, message, ok := parseKlogRecord(tc.line)
			if level != tc.level || message != tc.message || ok != tc.ok {
				t.Errorf("parseKlogRecord(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tc.line, level, message, ok, tc.level, tc.message, tc.ok)
			}
		})
	}
}

// The severity prefix picks the slog level and every record carries
// component=klog.
func TestKlogWriterMapsLevels(t *testing.T) {
	h := &bufferHandler{}
	w := &klogWriter{logger: slog.New(h)}
	for _, line := range []string{
		klogRecord('I', "attempting to acquire lease amrelay-x"),
		klogRecord('W', "watch of amrelay-x closed"),
		klogRecord('E', "Failed to update lock"),
		"a line without any header",
	} {
		if n, err := w.Write([]byte(line + "\n")); err != nil || n != len(line)+1 {
			t.Errorf("Write(%q) = (%d, %v), want (%d, nil)", line, n, err, len(line)+1)
		}
	}

	records := h.collected()
	if len(records) != 4 {
		t.Fatalf("the handler collected %d records, want 4", len(records))
	}
	want := []struct {
		level slog.Level
		msg   string
	}{
		{slog.LevelDebug, "attempting to acquire lease amrelay-x"},
		{slog.LevelWarn, "watch of amrelay-x closed"},
		{slog.LevelError, "Failed to update lock"},
		{slog.LevelDebug, "a line without any header"},
	}
	for i, r := range records {
		if r.Level != want[i].level {
			t.Errorf("record %d level = %v, want %v", i, r.Level, want[i].level)
		}
		if r.Message != want[i].msg {
			t.Errorf("record %d message = %q, want %q", i, r.Message, want[i].msg)
		}
		if v, ok := attrOf(t, r, "component"); !ok || v.String() != "klog" {
			t.Errorf("record %d component = %v (present %v), want klog", i, v, ok)
		}
	}
}

// The first record of a message logs at its mapped level, every identical
// repeat within the window logs at Debug with a repeats counter, and a
// different message logs at its mapped level again.
func TestKlogWriterRateLimitsRepeats(t *testing.T) {
	h := &bufferHandler{}
	w := &klogWriter{logger: slog.New(h)}

	conflict := klogRecord('E', "Error initially creating lease lock: already exists")
	rbac := klogRecord('E', "Failed to update lock: leases.coordination.k8s.io is forbidden")

	for i := 0; i < 3; i++ {
		if _, err := w.Write([]byte(conflict + "\n")); err != nil {
			t.Fatalf("Write the conflict record: %v", err)
		}
	}
	if _, err := w.Write([]byte(rbac + "\n")); err != nil {
		t.Fatalf("Write the rbac record: %v", err)
	}
	// The repeat window is per message: the conflict repeats again after the
	// rbac message and must keep counting its own repeats.
	if _, err := w.Write([]byte(conflict + "\n")); err != nil {
		t.Fatalf("Write the conflict record again: %v", err)
	}

	records := h.collected()
	if len(records) != 5 {
		t.Fatalf("the handler collected %d records, want 5", len(records))
	}
	want := []struct {
		level   slog.Level
		repeats bool
		count   int
	}{
		{slog.LevelError, false, 0},
		{slog.LevelDebug, true, 1},
		{slog.LevelDebug, true, 2},
		{slog.LevelError, false, 0},
		{slog.LevelDebug, true, 3},
	}
	for i, r := range records {
		if r.Level != want[i].level {
			t.Errorf("record %d level = %v, want %v", i, r.Level, want[i].level)
		}
		v, ok := attrOf(t, r, "repeats")
		if ok != want[i].repeats {
			t.Errorf("record %d repeats attribute present = %v, want %v", i, ok, want[i].repeats)
			continue
		}
		if ok && v.Int64() != int64(want[i].count) {
			t.Errorf("record %d repeats = %d, want %d", i, v.Int64(), want[i].count)
		}
	}
}
