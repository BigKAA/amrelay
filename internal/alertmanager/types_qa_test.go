// QA tests complementing types_test.go: the full precedence chain of Key()
// for a decorated alert whose relayed fingerprint is empty. Production never
// builds such an alert (the Alertmanager fingerprint survives when the final
// set is unchanged), but the order decides correctness whenever the relayed
// value is missing, so the ordering is pinned exhaustively.
package alertmanager

import "testing"

// TestQAKeyPrefersSourceOverEmptyRelayed pins the middle case of the Key()
// ordering: with source fields set and no relayed fingerprint, the source
// fingerprint still wins. Combined with TestAlertKeyAfterDecoration this
// covers every combination of the three key sources.
func TestQAKeyPrefersSourceOverEmptyRelayed(t *testing.T) {
	t.Parallel()

	a := Alert{
		Labels:            map[string]string{"alertname": "A", "team": "ops"},
		Fingerprint:       "",
		SourceLabels:      map[string]string{"alertname": "A", "team": "billing"},
		SourceFingerprint: "source-fp",
	}
	if got := a.Key(); got != "source-fp" {
		t.Errorf("Key = %q, want the source fingerprint %q even without a relayed fingerprint", got, "source-fp")
	}

	// The fallback of an undecorated alert (no source, no fingerprint) stays
	// keyed on the final label set: one entry per distinct content.
	bare := Alert{Labels: map[string]string{"alertname": "A"}}
	fallback := bare.Key()
	if fallback == "" || len(fallback) != 64 {
		t.Fatalf("fallback key = %q, want a 64 character digest", fallback)
	}
	if again := (Alert{Labels: map[string]string{"alertname": "A"}}).Key(); again != fallback {
		t.Errorf("recomputed fallback key = %q, want the stable %q", again, fallback)
	}
}
