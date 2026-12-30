package dispatcher

// fork.go renders the Keep-native DTO list for fork mode: one JSON array of
// AlertDto objects per batch, sent to POST {keep.url}/alerts/event
// (FR-F1). The DTO repeats the result of the fork's Prometheus provider
// formatter, pinned by the fixtures the formatter itself produced
// (fork_test.go reads internal/keep/testdata/fork_formatter_fixtures.json).
//
// Deliberate divergences from the fork formatter, forced by the relay model:
//
//   - The relayed alert only carries what the Alertmanager API v2 client
//     decodes (labels, annotations, times, generatorURL, fingerprint,
//     status). Input fields the formatter spreads into the DTO and its
//     payload through **alert (receivers, arbitrary extra fields) never
//     reach the dispatcher, so they are not reproduced.
//   - The Alertmanager zero-time sentinel 0001-01-01T00:00:00Z decodes into
//     the Go zero time: amrelay omits zero startsAt/endsAt (top level and
//     payload), the same rule BuildClassic applies.
//   - payload carries startsAt, endsAt, generatorURL and (for suppressed
//     events, FR-F4) silencedBy only.
//   - A label named url or description_format: the fork's setattr loop
//     writes the raw label value into these validated DTO fields and
//     serializes it, while the generic endpoint parses the payload into
//     AlertDto and rejects such a batch with 422 (AnyHttpUrl, the
//     markdown/html restriction). amrelay emits neither the field nor the
//     attribute (forkReservedAttributes).

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/BigKAA/amrelay/internal/state"
)

// Keep severity values of the fork's severity table.
const (
	forkSeverityCritical = "critical"
	forkSeverityHigh     = "high"
	forkSeverityWarning  = "warning"
	forkSeverityInfo     = "info"
	forkSeverityLow      = "low"
)

// forkEnvironmentDefault is the environment value the formatter uses when
// the alert carries no environment label.
const forkEnvironmentDefault = "unknown"

// forkSeverityTable maps the severity LABEL VALUE to the Keep severity, the
// table of the fork's Prometheus provider. The lookup uses the value as it
// arrives (values are not lowercased); an unknown or missing value defaults
// to info.
var forkSeverityTable = map[string]string{
	"critical": forkSeverityCritical,
	"error":    forkSeverityHigh,
	"high":     forkSeverityHigh,
	"warning":  forkSeverityWarning,
	"medium":   forkSeverityWarning,
	"info":     forkSeverityInfo,
	"low":      forkSeverityLow,
}

// forkReservedAttributes lists the AlertDto attribute names the fork
// formatter never turns into top-level attributes: its setattr loop
// (`getattr(alert_dto, label, None) is not None`) skips every name whose
// runtime attribute cannot be None, which is exactly the set of model fields
// with a non-null default in the fixture document's dto_fields section.
// Python attribute lookup is case-sensitive and label keys are lowercased,
// so only the declared attribute names match: lowercased forms like
// lastreceived, sourcelabels, firingcounter or commentscount never do, and
// the fork ADDS them as extras. url and description_format are the two
// deliberate divergences (see the header): their model default is None, the
// fork writes the raw label value into the validated fields through
// setattr, and the generic endpoint would reject such a batch with 422.
//
// TestForkReservedAttributesFollowModel derives this set from the fixture
// document and asserts the equality, so a fork model change surfaces at the
// next fixture regeneration. Names that collide with a fixed DTO field of
// this renderer are suppressed separately by forkFixedLowercaseFields.
var forkReservedAttributes = map[string]bool{
	"name":               true,
	"status":             true,
	"severity":           true,
	"lastReceived":       true,
	"firingCounter":      true,
	"unresolvedCounter":  true,
	"isFullDuplicate":    true,
	"isPartialDuplicate": true,
	"source":             true,
	"labels":             true,
	"pushed":             true,
	"deleted":            true,
	"dismissed":          true,
	"isNoisy":            true,
	"comments_count":     true,
	"enriched_fields":    true,
	// Deliberate divergences: the raw setattr value would poison the
	// validated fields on the generic endpoint.
	"url":                true,
	"description_format": true,
}

// forkFixedLowercaseFields lists the fixed DTO field names this renderer
// emits as all-lowercase JSON keys: a lowercased label with such a name
// would duplicate the fixed JSON key. The fork skips the same labels,
// because its runtime attribute is never None for them either - always-set
// model fields (id and friends) or values the formatter and its validators
// always provide (environment, service, annotations, payload, description,
// fingerprint, value/instance/job). environment is additionally popped into
// its DTO field before the extras are collected.
var forkFixedLowercaseFields = map[string]bool{
	"id": true, "name": true, "status": true, "severity": true,
	"environment": true, "service": true, "source": true, "labels": true,
	"annotations": true, "description": true, "payload": true,
	"fingerprint": true, "value": true, "instance": true, "job": true,
}

// BuildFork renders the events of one poll cycle as a JSON array of
// Keep-native DTOs that repeat the fork's Prometheus provider formatter
// (FR-F2, FR-F3, FR-F4). The order follows the event order (FR-P7) and the
// output is deterministic: fixed struct field order, extras appended in
// sorted key order, sorted map keys.
func BuildFork(events []state.Event) ([]byte, error) {
	if len(events) == 0 {
		return nil, fmt.Errorf("dispatcher: cannot build a payload for an empty event batch")
	}
	dtos := make([]forkAlert, 0, len(events))
	for _, e := range events {
		dtos = append(dtos, buildForkAlert(e))
	}
	body, err := json.Marshal(dtos)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: render fork payload: %w", err)
	}
	return body, nil
}

// buildForkAlert renders one event into one DTO. See the fixtures for the
// exact expected shape of every field.
func buildForkAlert(e state.Event) forkAlert {
	final := nonNilMap(e.Alert.Labels)
	annotations := nonNilMap(e.Alert.Annotations)
	lower := lowerKeys(final)
	lowerAnnotations := lowerKeys(annotations)

	// id and name: the alertname of the final labels (the formatter reads
	// the exact key "alertname" of the original label dict), else a random
	// UUID v4 per event.
	id := final["alertname"]
	if id == "" {
		id = newUUIDv4()
	}

	severity := forkSeverityTable[lower["severity"]]
	if severity == "" {
		severity = forkSeverityInfo
	}

	// environment is popped from the labels object into the top-level
	// field; "unknown" when the label is absent (an empty label value is
	// kept, mirroring the pop semantics).
	environment := forkEnvironmentDefault
	if v, ok := lower["environment"]; ok {
		environment = v
	}

	// service: the labels value first, else the annotation value, else
	// null. Existence checks, not emptiness: the formatter keeps an empty
	// value when the key exists.
	var service *string
	if v, ok := lower["service"]; ok {
		service = &v
	} else if v, ok := lowerAnnotations["service"]; ok {
		service = &v
	}

	// labels: final labels with lowercase keys, without environment.
	labels := make(map[string]string, len(lower))
	for k, v := range lower {
		if k == "environment" {
			continue
		}
		labels[k] = v
	}

	// annotations: annotations with lowercase keys, without the key that
	// the case-sensitive description pop removed before lowercasing. A
	// capital-D "Description" key survives and reappears lowercased.
	_, poppedDescription := annotations["description"]
	outAnnotations := make(map[string]string, len(lowerAnnotations))
	for k, v := range lowerAnnotations {
		if poppedDescription && k == "description" {
			continue
		}
		outAnnotations[k] = v
	}

	// description: the exact "description" annotation (an empty value falls
	// through), else the exact "summary" annotation (even empty), else the
	// id - the formatter's pop-or-get-or-id chain.
	description := annotations["description"]
	if description == "" {
		if summary, ok := annotations["summary"]; ok {
			description = summary
		} else {
			description = id
		}
	}

	// sourceLabels and sourceFingerprint: the originals, never the
	// configured values (FR-F3). The fork builds silence matchers from
	// sourceLabels. An undecorated alert (no configured labels) carries no
	// source fields: the alert labels and the alert fingerprint ARE the
	// originals then.
	sourceLabels := e.Alert.SourceLabels
	if sourceLabels == nil {
		sourceLabels = e.Alert.Labels
	}
	sourceLabels = nonNilMap(sourceLabels)
	sourceFingerprint := e.Alert.SourceFingerprint
	if sourceFingerprint == "" {
		sourceFingerprint = e.Alert.Fingerprint
	}

	return forkAlert{
		ID:           id,
		Name:         id,
		Status:       e.Status,
		Severity:     severity,
		LastReceived: e.DetectedAt.UTC().Format(time.RFC3339),
		Environment:  environment,
		Service:      service,
		Source:       []string{"prometheus"},
		Labels:       labels,
		Annotations:  outAnnotations,
		Description:  description,
		Payload:      forkPayloadOf(e),
		Fingerprint:  stringPtr(e.Alert.Fingerprint),

		SourceLabels:      sourceLabels,
		SourceFingerprint: stringPtr(sourceFingerprint),
		GeneratorURL:      stringPtr(e.Alert.GeneratorURL),
		StartsAt:          formatTime(e.Alert.StartsAt),
		EndsAt:            formatTime(e.Alert.EndsAt),
		Value:             lower["value"],
		Instance:          lower["instance"],
		Job:               lower["job"],
		Extra:             forkExtras(lower),
	}
}

// forkPayloadOf renders the payload object: the times and generatorURL the
// formatter keeps after the pops, plus silencedBy only for suppressed
// events (FR-F4, possibly empty list).
func forkPayloadOf(e state.Event) forkPayload {
	payload := forkPayload{
		StartsAt:     formatTime(e.Alert.StartsAt),
		EndsAt:       formatTime(e.Alert.EndsAt),
		GeneratorURL: e.Alert.GeneratorURL,
	}
	if e.Status == state.StatusSuppressed {
		silencedBy := e.Alert.Status.SilencedBy
		if silencedBy == nil {
			silencedBy = []string{}
		}
		payload.SilencedBy = &silencedBy
	}
	return payload
}

// forkExtras collects the top-level label attributes the fork formatter
// adds: every lowercase label except the fixed DTO field names (an extra
// with such a name would duplicate the fixed JSON key) and the reserved
// names the AlertDto already carries - plus the url and description_format
// divergences (see forkReservedAttributes).
func forkExtras(lower map[string]string) map[string]any {
	var extra map[string]any
	for k, v := range lower {
		if forkFixedLowercaseFields[k] || forkReservedAttributes[k] {
			continue
		}
		if extra == nil {
			extra = make(map[string]any, len(lower))
		}
		extra[k] = v
	}
	return extra
}

// lowerKeys returns a copy of the map with lowercase keys. Distinct keys
// that collapse onto one lowercase form (the configured Team and the
// Alertmanager team are both valid, distinct Prometheus labels) resolve
// deterministically: the keys are applied in sorted order, so the key that
// sorts last in byte order wins its value, no matter which order the map
// iteration happens to produce. The fork collapses the same collision into
// one DTO key as well.
func lowerKeys(m map[string]string) map[string]string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(map[string]string, len(m))
	for _, k := range keys {
		out[strings.ToLower(k)] = m[k]
	}
	return out
}

// stringPtr renders s for JSON, nil when empty so the key renders as null.
func stringPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// newUUIDv4 generates a random RFC 4122 version 4 UUID. crypto/rand.Read
// never returns an error and always fills the buffer (Go documentation), so
// the error is discarded explicitly.
func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])      //nolint:gosec // crypto/rand is the CSPRNG; Read cannot fail
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// forkAlert is one element of the JSON array sent to POST /alerts/event.
// The field order fixes the rendered JSON key order; the Extra attributes
// are appended after the fixed fields in sorted key order (MarshalJSON).
type forkAlert struct {
	ID                string            `json:"id"`
	Name              string            `json:"name"`
	Status            string            `json:"status"`
	Severity          string            `json:"severity"`
	LastReceived      string            `json:"lastReceived"`
	Environment       string            `json:"environment"`
	Service           *string           `json:"service"`
	Source            []string          `json:"source"`
	Labels            map[string]string `json:"labels"`
	Annotations       map[string]string `json:"annotations"`
	Description       string            `json:"description"`
	Payload           forkPayload       `json:"payload"`
	Fingerprint       *string           `json:"fingerprint"`
	SourceLabels      map[string]string `json:"sourceLabels"`
	SourceFingerprint *string           `json:"sourceFingerprint"`
	GeneratorURL      *string           `json:"generatorURL"`
	StartsAt          *string           `json:"startsAt"`
	EndsAt            *string           `json:"endsAt"`
	Value             string            `json:"value"`
	Instance          string            `json:"instance"`
	Job               string            `json:"job"`

	// Extra carries the top-level label attributes (forkExtras); it renders
	// after the fixed fields.
	Extra map[string]any `json:"-"`
}

// forkPayload is the payload object of one DTO.
type forkPayload struct {
	StartsAt     *string   `json:"startsAt,omitempty"`
	EndsAt       *string   `json:"endsAt,omitempty"`
	GeneratorURL string    `json:"generatorURL,omitempty"`
	SilencedBy   *[]string `json:"silencedBy,omitempty"`
}

// MarshalJSON renders the fixed fields first and appends the Extra
// attributes in sorted key order, so the output is deterministic.
func (a forkAlert) MarshalJSON() ([]byte, error) {
	// The shadow type drops the MarshalJSON method; the Extra field keeps
	// its json:"-" tag and stays out of the fixed part.
	type forkAlertFixed forkAlert
	fixed, err := json.Marshal(forkAlertFixed(a))
	if err != nil {
		return nil, err
	}
	if len(a.Extra) == 0 {
		return fixed, nil
	}
	keys := make([]string, 0, len(a.Extra))
	for k := range a.Extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buf := bytes.NewBuffer(fixed[:len(fixed)-1]) // strip the closing brace
	for _, k := range keys {
		key, err := json.Marshal(k)
		if err != nil {
			return nil, err
		}
		value, err := json.Marshal(a.Extra[k])
		if err != nil {
			return nil, err
		}
		if buf.Len() > 1 {
			buf.WriteByte(',')
		}
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(value)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}
