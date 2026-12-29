// Test helpers for capturing server error output.
package server

import (
	"bytes"
	"sync"
)

// captureWriter is a thread-safe buffer for log output written from server
// goroutines while the test reads it.
type captureWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *captureWriter) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

// String returns the captured output.
func (c *captureWriter) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}
