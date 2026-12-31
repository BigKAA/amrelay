// Test for the WEB UI mount rule: Mount goes through Telemetry.Handle, so
// it follows the same before-Start rule as the API server's Handle.
package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/server/ui"
)

// TestUIMountOnServingTelemetryPanics pins the wiring rule the main command
// must follow: the UI is mounted before telemetry.Start, and a Mount on a
// server that already serves panics instead of mutating a serving mux.
func TestUIMountOnServingTelemetryPanics(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	pages, err := ui.New(ui.Options{Enabled: true, RefreshInterval: 5 * time.Second, Version: "test"})
	if err != nil {
		t.Fatalf("ui.New: %v", err)
	}

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("Mount on a serving telemetry server did not panic")
			return
		}
		msg, ok := r.(string)
		if !ok {
			t.Errorf("panic value %v is not a string", r)
			return
		}
		if !strings.Contains(msg, "before Start") {
			t.Errorf("panic message %q does not name the before-Start rule", msg)
		}
	}()
	pages.Mount(tel)
}
