// Alert types decoded from the Alertmanager API v2 alerts endpoint.
package alertmanager

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"sort"
	"strings"
	"time"
)

// Alert is one entry of GET /api/v2/alerts. Fields amrelay does not need
// (receivers, id, updatedAt) are ignored by the JSON decoder.
type Alert struct {
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     time.Time         `json:"startsAt"`
	EndsAt       time.Time         `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
	Status       Status            `json:"status"`

	// SourceLabels and SourceFingerprint hold the labels and the fingerprint
	// as Alertmanager sent them. The relay sets them when configured labels
	// are applied to a target (package labels); they are never decoded from
	// an Alertmanager response and never serialized into one.
	SourceLabels      map[string]string `json:"-"`
	SourceFingerprint string            `json:"-"`
}

// Status is the alert status block.
type Status struct {
	State       string   `json:"state"` // "active" or "suppressed"
	SilencedBy  []string `json:"silencedBy"`
	InhibitedBy []string `json:"inhibitedBy"`
}

// keySeparator joins label pairs for the fingerprint fallback. The byte 0xFF
// cannot occur in a label name (Prometheus label names are [a-zA-Z0-9_]) nor
// in a label value: values arrive as JSON strings and are therefore valid
// UTF-8, and 0xFF is never legal in UTF-8. Joining with it is unambiguous.
const keySeparator = "\xff"

// Key returns the tracking key of the alert: the source fingerprint when the
// alert has been decorated with configured labels, otherwise the Alertmanager
// fingerprint, otherwise a fallback computed as the hex SHA-256 over the
// sorted name=value label pairs joined with keySeparator. The fallback hashes
// the source labels when the source fields are set and both fingerprints are
// empty (a hand-made payload): the Alertmanager identity wins in that corner
// too. Callers never see the fallback for real Alertmanager responses (they
// always carry a fingerprint); it only keeps keys unique for hand-made or
// proxied payloads.
//
// The source fingerprint wins after decoration on purpose: with the override
// conflict policy, two Alertmanager alerts that differ only in an overridden
// label collapse into the same final label set and the same relayed
// fingerprint. The state tracker must still track them as two alerts,
// otherwise their content changes would flip-flop every poll.
func (a Alert) Key() string {
	if a.SourceFingerprint != "" {
		return a.SourceFingerprint
	}
	if a.Fingerprint != "" {
		return a.Fingerprint
	}
	labels := a.Labels
	if a.SourceLabels != nil {
		labels = a.SourceLabels
	}
	pairs := make([]string, 0, len(labels))
	for name, value := range labels {
		pairs = append(pairs, name+"="+value)
	}
	sort.Strings(pairs)
	sum := sha256.Sum256([]byte(strings.Join(pairs, keySeparator)))
	return hex.EncodeToString(sum[:])
}

// SameContent reports whether two alerts carry the same payload: labels,
// annotations, startsAt (compared with time.Time.Equal, so the same instant
// in different time zones matches) and generatorURL.
//
// EndsAt, Status and Fingerprint are excluded on purpose: Alertmanager
// rewrites endsAt on every send, and the status is handled as a separate
// state transition (silenced or not), not as a content change.
func (a Alert) SameContent(b Alert) bool {
	return maps.Equal(a.Labels, b.Labels) &&
		maps.Equal(a.Annotations, b.Annotations) &&
		a.StartsAt.Equal(b.StartsAt) &&
		a.GeneratorURL == b.GeneratorURL
}
