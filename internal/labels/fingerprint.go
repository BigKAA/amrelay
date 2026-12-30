// Fingerprint computation over the final label set of one target: the
// deduplication identity Keep sees for every decorated alert.
package labels

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
)

// fpSeparator joins the target name and the name=value pairs inside the
// fingerprint input. It is the single byte 0xFF, written as the Go escape
// "\xff" so the source stays ASCII.
//
// The byte cannot forge a pair boundary, so the joined input is unambiguous:
// every input string is valid UTF-8, and 0xFF is never legal in UTF-8, so no
// input string can contain the raw byte. Alertmanager label names and values
// come from JSON decoding, which coerces invalid bytes to U+FFFD; configured
// label names and values come from YAML decoding, which accepts UTF-8
// documents only. Target names and configured label names are additionally
// ASCII by config validation; decoded Alertmanager label names carry no
// ASCII restriction, but they are valid UTF-8 like every decoded string. Two
// different (target, labels) pairs can therefore never produce the same
// input bytes.
//
// The format must never change silently: Keep deduplicates alerts by this
// value. The pinned literals in fingerprint_test.go are the compatibility
// anchor; changing them is a breaking format change.
const fpSeparator = "\xff"

// Fingerprint returns the relayed fingerprint as hex SHA-256 over the target
// name and the sorted name=value pairs, all joined with fpSeparator. The
// same label set in different map iteration orders yields the same value.
func Fingerprint(target string, labels map[string]string) string {
	pairs := make([]string, 0, len(labels))
	for name, value := range labels {
		pairs = append(pairs, name+"="+value)
	}
	sort.Strings(pairs)
	sum := sha256.Sum256([]byte(target + fpSeparator + strings.Join(pairs, fpSeparator)))
	return hex.EncodeToString(sum[:])
}
