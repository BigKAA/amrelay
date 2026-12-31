// Sanitized rendering of transport errors (FR-P discipline): the text of a
// *url.Error carries the full upstream URL including the raw query, and the
// query is caller input of unbounded length - it must not reach API answer
// bodies, log lines or audit records.
package alertmanager

import (
	"errors"
	"net/url"
	"strings"
	"unicode"
)

// maxTransportErrorChars caps a rendered transport error, counted in runes
// after the control characters are stripped. The text reaches the 502 answer
// body of the silence API, the facade Warn log line and the audit record;
// 200 runes are enough to name the method, the URL path and the cause while
// the raw query (up to the header limit, about 1 MiB) stays out.
const maxTransportErrorChars = 200

// TransportErrorText renders err for an answer body, a log line or an audit
// record. A *url.Error (the shape every transport failure of the HTTP client
// takes) is rendered as "<method> <scheme>://<host><path>: <cause>" with the
// query dropped; any other error keeps its own text. Both shapes are
// stripped of control characters and capped at maxTransportErrorChars runes,
// so a hostile upstream URL or cause cannot forge log lines or bloat
// answers.
func TransportErrorText(err error) string {
	if err == nil {
		return ""
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		return CleanText(ue.Op+" "+transportURL(ue.URL)+": "+ue.Err.Error(), maxTransportErrorChars)
	}
	return CleanText(err.Error(), maxTransportErrorChars)
}

// transportURL renders the request URL of a url.Error without its query and
// fragment: the query is forwarded caller input of unbounded length and never
// helps an operator identify the request. A URL that does not parse keeps
// everything from the first byte up to a question mark; without one it is
// kept as it is.
func transportURL(raw string) string {
	if u, err := url.Parse(raw); err == nil {
		u.RawQuery = ""
		u.Fragment = ""
		u.User = nil
		return u.String()
	}
	if i := strings.IndexByte(raw, '?'); i >= 0 {
		return raw[:i]
	}
	return raw
}

// CleanText strips control characters (they cannot appear in a legit error
// or audit text but could forge log lines) and caps the result at maxRunes
// runes, counted after stripping. It is the shared bounder for every
// caller-supplied or upstream-supplied text that reaches an API answer, a
// log line or an audit record: the other packages bound their echoed
// request fields through it so the limits stay one implementation.
func CleanText(s string, maxRunes int) string {
	var b strings.Builder
	b.Grow(len(s))
	n := 0
	for _, r := range s {
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
		n++
		if n >= maxRunes {
			break
		}
	}
	return b.String()
}
