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
// fingerprint input. Its bytes are 0xC3 0xBF, the UTF-8 encoding of U+00FF,
// and they pin the format the test vectors were computed with; writing them
// as the Go escape "\u00ff" keeps the source ASCII.
//
// The separator cannot occur in a target name ([a-z0-9_-]) nor in a label
// name ([a-zA-Z0-9_]): both are ASCII only, so the boundary between the
// target and the pair list is unambiguous. It can occur inside a label value
// (as the character U+00FF), so the input is not injection-proof against
// adversarial values; the result is a deduplication hash, not a parsed
// encoding, which keeps that harmless.
//
// The format must never change silently: Keep deduplicates alerts by this
// value. The pinned literals in fingerprint_test.go are the compatibility
// anchor; changing them is a breaking format change.
const fpSeparator = "\u00ff"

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
