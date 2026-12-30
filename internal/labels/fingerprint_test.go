// Tests for the relayed fingerprint: the pinned format vectors (computed
// independently with Python hashlib), order independence, target sensitivity
// and the output shape.
package labels

import (
	"regexp"
	"testing"
)

// hexDigest matches exactly 64 lowercase hex characters, the only shape a
// relayed fingerprint may have.
var hexDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

// TestFingerprintPinnedVectors pins the byte format with vectors computed
// independently with Python hashlib, for example over
// b'\xff'.join([b'billing', b'alertname=DiskFull', b'team=ops']). The format
// must never change silently: Keep deduplicates alerts by this value.
// Changing these literals is a breaking format change, not a test fix.
func TestFingerprintPinnedVectors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		target string
		labels map[string]string
		want   string
	}{
		{
			name:   "billing",
			target: "billing",
			labels: map[string]string{"alertname": "DiskFull", "team": "ops"},
			want:   "858ec5b4648a2bd5541e73dee47b72a306be1e7e28fc65d200e5d6da98da8211",
		},
		{
			name:   "other",
			target: "other",
			labels: map[string]string{"alertname": "DiskFull", "team": "ops"},
			want:   "b6e1403c779cf6acfc540ad327d391fac58dc06eb5b6bc0da429f738d9f8c7b2",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Fingerprint(tc.target, tc.labels)
			if got != tc.want {
				t.Fatalf("Fingerprint(%q, %v) = %s, want the pinned %s", tc.target, tc.labels, got, tc.want)
			}
			if !hexDigest.MatchString(got) {
				t.Errorf("fingerprint %q is not 64 lowercase hex characters", got)
			}
		})
	}
}

// TestFingerprintOrderIndependent pins determinism against map iteration
// order: the same label set built in different orders hashes to one value.
func TestFingerprintOrderIndependent(t *testing.T) {
	t.Parallel()

	first := Fingerprint("billing", map[string]string{"alertname": "DiskFull", "team": "ops", "env": "prod"})
	second := Fingerprint("billing", map[string]string{"env": "prod", "team": "ops", "alertname": "DiskFull"})
	third := Fingerprint("billing", map[string]string{"team": "ops", "env": "prod", "alertname": "DiskFull"})
	if first != second || second != third {
		t.Fatalf("map iteration order changed the fingerprint: %s / %s / %s", first, second, third)
	}
}

// TestFingerprintTargetSensitivity pins that the target name is part of the
// input: the same labels under two targets must not collide, otherwise two
// Alertmanagers relaying the same alert would deduplicate each other away.
func TestFingerprintTargetSensitivity(t *testing.T) {
	t.Parallel()

	labels := map[string]string{"alertname": "DiskFull", "team": "ops"}
	billing := Fingerprint("billing", labels)
	other := Fingerprint("other", labels)
	if billing == other {
		t.Fatal("the same labels under different targets produced the same fingerprint")
	}
	// The pinned vectors prove the exact values; this test pins only the
	// inequality so a format change cannot silently drop the target.
}

// TestFingerprintEmptyLabels pins the empty and nil label set: both hash to
// the same value, deterministically.
func TestFingerprintEmptyLabels(t *testing.T) {
	t.Parallel()

	empty := Fingerprint("billing", map[string]string{})
	nilMap := Fingerprint("billing", nil)
	if empty != nilMap {
		t.Fatalf("empty and nil labels differ: %s / %s", empty, nilMap)
	}
	if again := Fingerprint("billing", nil); again != empty {
		t.Fatalf("recomputation changed the value: %s / %s", empty, again)
	}
	if !hexDigest.MatchString(empty) {
		t.Errorf("fingerprint %q is not 64 lowercase hex characters", empty)
	}
}

// TestFingerprintUTF8RoundTrip pins that non-ASCII names and values survive
// the computation deterministically: the same UTF-8 label set recomputed is
// byte-identical, and it differs from a value with a changed rune.
func TestFingerprintUTF8RoundTrip(t *testing.T) {
	t.Parallel()

	labels := map[string]string{"alertname": "DiskFull", "note": "значение ÿ", "команда": "ops"}
	first := Fingerprint("billing", labels)
	second := Fingerprint("billing", map[string]string{"команда": "ops", "note": "значение ÿ", "alertname": "DiskFull"})
	if first != second {
		t.Fatalf("UTF-8 labels are not deterministic: %s / %s", first, second)
	}
	// U+00FF encodes to the bytes C3 BF: neither byte is the raw 0xFF
	// separator, so the value stays distinguishable from a pair boundary.
	altered := map[string]string{"alertname": "DiskFull", "note": "значение y", "команда": "ops"}
	if Fingerprint("billing", altered) == first {
		t.Fatal("a changed UTF-8 value produced the same fingerprint")
	}
	if !hexDigest.MatchString(first) {
		t.Errorf("fingerprint %q is not 64 lowercase hex characters", first)
	}
}

// TestFingerprintSeparatorCannotBeForged pins the injection resistance of the
// single-byte separator: no value the Alertmanager client can produce may
// forge a pair boundary inside the fingerprint input.
func TestFingerprintSeparatorCannotBeForged(t *testing.T) {
	t.Parallel()

	t.Run("U+00FF in a value does not forge a boundary", func(t *testing.T) {
		t.Parallel()
		// If the separator could appear inside a value, the single label
		// a="x<U+00FF>b=y" would hash to the same bytes as the two-label set
		// {a=x, b=y}. U+00FF encodes to C3 BF, and neither byte is 0xFF.
		forged := Fingerprint("t", map[string]string{"a": "x\u00ffb=y"})
		twoLabels := Fingerprint("t", map[string]string{"a": "x", "b": "y"})
		if forged == twoLabels {
			t.Fatal("a value carrying U+00FF forged the pair boundary of the two-label set")
		}
		if !hexDigest.MatchString(forged) {
			t.Errorf("fingerprint %q is not 64 lowercase hex characters", forged)
		}
		if !hexDigest.MatchString(twoLabels) {
			t.Errorf("fingerprint %q is not 64 lowercase hex characters", twoLabels)
		}
	})

	t.Run("a raw 0xFF byte would forge one", func(t *testing.T) {
		t.Parallel()
		// The counterfactual that justifies the UTF-8 argument in the
		// fpSeparator doc: a Go string may hold the raw byte, and such a
		// value would hash exactly like the two-label set. This documents
		// the trust boundary, not a bug: decoded JSON values are valid
		// UTF-8 and can never carry the raw byte (the decoder coerces it
		// to U+FFFD). If this equality ever stops holding, the format or
		// its preconditions changed and the pinned vectors must be revisited.
		raw := Fingerprint("t", map[string]string{"a": "x\xffb=y"})
		twoLabels := Fingerprint("t", map[string]string{"a": "x", "b": "y"})
		if raw != twoLabels {
			t.Fatalf("a raw 0xFF value no longer forges the boundary: %s vs %s; the fpSeparator doc must be revisited", raw, twoLabels)
		}
	})
}
