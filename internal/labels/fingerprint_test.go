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
// independently (Python hashlib). The format must never change silently:
// Keep deduplicates alerts by this value. Changing these literals is a
// breaking format change, not a test fix.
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
			want:   "c712e84f2725849d3168fd65d1be08f4e49d2485ae2e89f405b52aa1575ed1c6",
		},
		{
			name:   "other",
			target: "other",
			labels: map[string]string{"alertname": "DiskFull", "team": "ops"},
			want:   "2ab007cca3a45dde0469e41ff20afc9d330d1da6b81400937ddfe7159f0195d4",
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
// byte-identical, and it differs from a value with the separator bytes
// spelled differently.
func TestFingerprintUTF8RoundTrip(t *testing.T) {
	t.Parallel()

	labels := map[string]string{"alertname": "DiskFull", "note": "значение ÿ", "команда": "ops"}
	first := Fingerprint("billing", labels)
	second := Fingerprint("billing", map[string]string{"команда": "ops", "note": "значение ÿ", "alertname": "DiskFull"})
	if first != second {
		t.Fatalf("UTF-8 labels are not deterministic: %s / %s", first, second)
	}
	// A value with the literal U+00FF and one with a different rune must not
	// collide; the separator bytes stay distinguishable inside values.
	altered := map[string]string{"alertname": "DiskFull", "note": "значение y", "команда": "ops"}
	if Fingerprint("billing", altered) == first {
		t.Fatal("a changed UTF-8 value produced the same fingerprint")
	}
	if !hexDigest.MatchString(first) {
		t.Errorf("fingerprint %q is not 64 lowercase hex characters", first)
	}
}
