// Tests for the counting limiter: bounded capacity, non-blocking refusal,
// release returning a slot, the unlimited shapes, and the tolerance of an
// unbalanced Release.
package limit

import "testing"

func TestBoundedLimiterRefusesBeyondCapacity(t *testing.T) {
	l := New(2)
	if !l.TryAcquire() {
		t.Fatal("the first TryAcquire call must succeed")
	}
	if !l.TryAcquire() {
		t.Fatal("the second TryAcquire call must succeed")
	}
	if l.TryAcquire() {
		t.Error("TryAcquire past the capacity must fail without blocking")
	}
	l.Release()
	if !l.TryAcquire() {
		t.Error("TryAcquire after a Release must succeed")
	}
	if l.TryAcquire() {
		t.Error("TryAcquire past the capacity must fail again")
	}
}

func TestUnbalancedReleaseIsIgnored(t *testing.T) {
	l := New(1)
	l.Release() // no matching TryAcquire: must be ignored, not underflow
	if !l.TryAcquire() {
		t.Fatal("TryAcquire must succeed after an ignored Release")
	}
	if l.TryAcquire() {
		t.Error("the unbalanced Release must not have created a second slot")
	}
}

func TestUnlimitedLimiterAlwaysSucceeds(t *testing.T) {
	for _, l := range []*Limiter{nil, New(0), New(-3)} {
		for i := 0; i < 100; i++ {
			if !l.TryAcquire() {
				t.Fatalf("unlimited limiter (nil=%v) refused at iteration %d", l == nil, i)
			}
		}
		l.Release()
		l.Release()
	}
}
