// Package limit provides the process-wide concurrency limiter shared by the
// HTTP surfaces that call the same Alertmanager upstreams: the Alertmanager
// facade and the silence API. Both buffer whole upstream answers in memory,
// so an unbounded number of concurrent upstream calls could multiply that
// memory without a ceiling; one limiter handed to both handlers keeps the
// combined width of all upstream calls - facade forwards and silence API
// reads and writes together - proportional to a single configured number.
//
// The limiter is non-blocking: a caller that finds no free slot answers its
// own client immediately (503) instead of queueing.
package limit

// MaxConcurrentForwards is the number of upstream slots the service hands
// out at once by default. Every upstream answer is buffered whole - the body
// cap alone allows 32 MiB per answer - so the constant keeps the worst case
// proportional to one fixed number while leaving the fork's provider ample
// parallel load. It is the default the wiring passes to limit.New; tests may
// build smaller limiters through the handler options.
const MaxConcurrentForwards = 32

// Limiter is a counting semaphore with a non-blocking TryAcquire. The zero
// value is not usable; build one with New. All methods tolerate a nil
// receiver: a nil limiter (and one built with n <= 0) is unlimited and every
// TryAcquire succeeds, which keeps handler construction simple and lets
// tests run unbounded.
type Limiter struct {
	// slots is nil for an unlimited limiter.
	slots chan struct{}
}

// New returns a limiter with n slots. n <= 0 means unlimited: every
// TryAcquire succeeds and Release does nothing.
func New(n int) *Limiter {
	if n <= 0 {
		return &Limiter{}
	}
	return &Limiter{slots: make(chan struct{}, n)}
}

// TryAcquire takes one slot without blocking and reports success. On an
// unlimited limiter it always succeeds.
func (l *Limiter) TryAcquire() bool {
	if l == nil || l.slots == nil {
		return true
	}
	select {
	case l.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// Release returns one slot. On an unlimited limiter it does nothing. A
// Release without a matching successful TryAcquire is ignored, so an
// unbalanced Release cannot bring down the limiter.
func (l *Limiter) Release() {
	if l == nil || l.slots == nil {
		return
	}
	select {
	case <-l.slots:
	default:
	}
}
