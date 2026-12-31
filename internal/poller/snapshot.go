// Status snapshot types shared between the poller goroutines and telemetry
// readers. A Status is a plain copyable value: the target goroutine builds a
// fresh one after every poll and publishes it through an atomic pointer, so
// readers never wait on locks and never observe a half-written snapshot.
package poller

import "time"

// URLState is the state of one URL in the last poll.
type URLState string

const (
	// URLUnknown means the URL has not been polled yet.
	URLUnknown URLState = "unknown"
	// URLUp means the URL answered with 2xx and a valid body.
	URLUp URLState = "up"
	// URLDown means the last poll of this URL failed.
	URLDown URLState = "down"
)

// URLStatus is the last known state of one configured URL.
type URLStatus struct {
	URL   string
	State URLState
	// Error explains why the last poll of this URL failed; empty when it
	// succeeded. Error texts carry no secrets: the alertmanager client
	// deliberately omits response bodies and the configuration rejects
	// credentials in URLs.
	Error string
}

// Status is the state snapshot of one target, written by the target
// goroutine after every poll and read by anyone without locks (FR-O5, FR-O3).
type Status struct {
	Target string
	// Owned reports whether this replica owns the target (FR-O5). False
	// while the target waits for its coordinator grant or after a loss:
	// the unowned snapshot carries unknown URLs, no poll time and zero
	// counters.
	Owned               bool
	URLs                []URLStatus   // in configured order
	Up                  bool          // at least one URL answered in the last poll
	LastPoll            time.Time     // zero before the first poll
	LastDuration        time.Duration // wall time of the last poll (all URLs)
	LastError           string        // error of the last fully failed poll; empty when the last poll succeeded
	ConsecutiveFailures int           // polls in a row with every URL down
	Firing              int           // active alerts after the last successful poll
	Suppressed          int           // alerts under silence after the last successful poll
}

// clone returns a deep copy: mutating the copy never changes what the next
// read of the published snapshot returns.
func (s Status) clone() Status {
	c := s
	if s.URLs != nil {
		c.URLs = make([]URLStatus, len(s.URLs))
		copy(c.URLs, s.URLs)
	}
	return c
}
