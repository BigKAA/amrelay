// QA tests for the klog bridge writer: one Write is one slog record even for
// hostile payloads (multi-line messages, "] " in the message, trailing
// newlines, binary garbage), no payload can panic the bridge, and the
// rate-limit table stays bounded however many distinct messages arrive.
package coordination

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// TestQAKlogWriterOneRecordPerWrite feeds the writer one hostile payload per
// Write call: a multi-line klog record, a record whose message contains "] ",
// a record with a trailing newline, and raw binary garbage. Every call must
// produce exactly one slog record with component=klog, keep the message
// verbatim, and never panic.
func TestQAKlogWriterOneRecordPerWrite(t *testing.T) {
	h := &bufferHandler{}
	w := &klogWriter{logger: slog.New(h)}

	payloads := []string{
		klogRecord('E', "panic: boom\ngoroutine 7 [running]:\nmain.main()"),
		klogRecord('W', "the header separator ] appears here"),
		klogRecord('I', "trailing content\n"),
		"\x00\x01\x02binary\xff\xfe garbage without any header",
		klogRecord('E', "E1231 10:00:00.000000   1 nested.go:1] looks like a nested record"),
	}
	for i, payload := range payloads {
		func() {
			// A panic in Write would take client-go's logging down with it;
			// recover here so the failure names the payload.
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("payload %d panicked the writer: %v", i, r)
				}
			}()
			if n, err := w.Write([]byte(payload)); err != nil || n != len(payload) {
				t.Errorf("payload %d: Write = (%d, %v), want (%d, nil)", i, n, err, len(payload))
			}
		}()
	}

	records := h.collected()
	if len(records) != len(payloads) {
		t.Fatalf("the handler collected %d records, want one per Write (%d)", len(records), len(payloads))
	}
	// The multi-line payload stays one record: the continuation lines are
	// part of the message, never split into separate records.
	if msg := records[0].Message; !strings.Contains(msg, "goroutine 7 [running]:") {
		t.Errorf("multi-line message = %q, want the continuation lines kept", msg)
	}
	if msg := records[1].Message; !strings.Contains(msg, "] appears here") {
		t.Errorf("message with \"] \" = %q, want it kept verbatim", msg)
	}
	// The severity of each payload still maps by its header: error, warn,
	// debug (info), debug (unparsed binary), error (nested-looking).
	wantLevels := []slog.Level{slog.LevelError, slog.LevelWarn, slog.LevelDebug, slog.LevelDebug, slog.LevelError}
	for i, r := range records {
		if r.Level != wantLevels[i] {
			t.Errorf("record %d level = %v, want %v", i, r.Level, wantLevels[i])
		}
		if v, ok := attrOf(t, r, "component"); !ok || v.String() != "klog" {
			t.Errorf("record %d component = %v (present %v), want klog", i, v, ok)
		}
	}
}

// TestQAKlogWriterRateLimitTableBounded pushes more distinct messages through
// the rate limiter than the table bound: the table must reset (an old message
// logs at its mapped level again instead of staying a counted repeat forever)
// and its size must stay at the bound however many messages arrive - no leak.
func TestQAKlogWriterRateLimitTableBounded(t *testing.T) {
	h := &bufferHandler{}
	w := &klogWriter{logger: slog.New(h)}

	first := klogRecord('E', "distinct message 00000")
	distinct := func(i int) string {
		return klogRecord('E', fmt.Sprintf("distinct message %05d", i))
	}

	// Fill the table to the bound: the first message plus klogSeenMax-1 more
	// distinct ones land as full-level records; the table is now full.
	if _, err := w.Write([]byte(first + "\n")); err != nil {
		t.Fatalf("write the first record: %v", err)
	}
	for i := 1; i < klogSeenMax; i++ {
		if _, err := w.Write([]byte(distinct(i) + "\n")); err != nil {
			t.Fatalf("write distinct record %d: %v", i, err)
		}
	}
	if got := len(w.seen); got != klogSeenMax {
		t.Fatalf("the rate-limit table holds %d entries, want the bound %d", got, klogSeenMax)
	}

	// The message after the bound resets the table: the 256-entry table is
	// dropped, so the first message is forgotten and its repeat logs at the
	// mapped level again instead of as a Debug repeat.
	if _, err := w.Write([]byte(distinct(klogSeenMax) + "\n")); err != nil {
		t.Fatalf("write the record past the bound: %v", err)
	}
	if got := len(w.seen); got != 1 {
		t.Fatalf("the table holds %d entries after the bound, want the reset to have kept only the new message", got)
	}
	if _, err := w.Write([]byte(first + "\n")); err != nil {
		t.Fatalf("write the forgotten first record: %v", err)
	}
	records := h.collected()
	last := records[len(records)-1]
	if last.Level != slog.LevelError {
		t.Errorf("the forgotten message logged at %v, want Error: the table reset must re-admit it at full level", last.Level)
	}
	if _, ok := attrOf(t, last, "repeats"); ok {
		t.Error("the forgotten message logged with a repeats attribute, want a plain full-level record")
	}

	// A sustained flood of distinct messages keeps the table at the bound:
	// no growth, no leak.
	for i := klogSeenMax + 1; i < klogSeenMax*8; i++ {
		if _, err := w.Write([]byte(distinct(i) + "\n")); err != nil {
			t.Fatalf("write flood record %d: %v", i, err)
		}
	}
	if got := len(w.seen); got > klogSeenMax {
		t.Fatalf("the table grew to %d entries under the flood, want the bound %d", got, klogSeenMax)
	}
}
