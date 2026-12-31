// Package audit renders and writes the audit records of silence write
// operations (FR-S7). Every create and delete - through the silence
// management API or through the Alertmanager facade - produces exactly one
// Info record through the application logger, with the target, the silence
// id, the matchers, the author, the request source and the result, so an
// operator can reconstruct who silenced what, from where and what happened.
//
// The record is built in this one place so the API and the facade cannot
// drift apart in what they record. Secret discipline: the record carries the
// matcher expressions, the comment and the author the caller supplied, but
// never request headers or credentials - the matchers and texts are what the
// operator asked Alertmanager to silence, not connection data.
package audit

import (
	"log/slog"
	"net"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// Event kinds, the value of the event attribute.
const (
	EventCreated = "silence_created"
	EventDeleted = "silence_deleted"
)

// Request sources, the value of the source attribute.
const (
	SourceAPI    = "api"
	SourceFacade = "facade"
)

// Result values for the usual outcomes; failures carry the sanitized error
// text in the result attribute instead.
const (
	ResultCreated        = "created"
	ResultDeleted        = "deleted"
	ResultAlreadyAbsent  = "already_absent"
	ResultAlreadyExpired = "already_expired"
)

// Entry is one silence write operation to record. The zero fields are
// rendered as empty values, never skipped, so every record has the same
// attribute shape and log queries stay simple.
type Entry struct {
	Source    string                 // api or facade
	Event     string                 // silence_created or silence_deleted
	Target    string                 // amrelay target
	SilenceID string                 // id assigned by Alertmanager, when known
	Matchers  []alertmanager.Matcher // matcher expressions of the silence
	CreatedBy string                 // author the caller supplied
	Comment   string                 // comment the caller supplied
	Subject   string                 // authenticated API subject, empty when authentication is off
	Remote    string                 // remote address of the request; Log records the host only
	Result    string                 // created, deleted, already_absent, already_expired or the error text
}

// MaxCallerFieldRunes bounds the caller-supplied texts of an audit record:
// createdBy and comment arrive in request bodies of up to 64 KiB (Silence
// API) or 1 MiB (facade) and would otherwise reach every record unbounded,
// including the record of a failed create. 500 runes match the bound the
// Alertmanager client already applies to upstream error texts and are
// enough to identify the author and the intent.
const MaxCallerFieldRunes = 500

// CallerText bounds a caller-supplied audit field: control characters are
// stripped (they could forge log lines) and the text is capped at
// MaxCallerFieldRunes runes. The Silence API and the facade apply it where
// they build the Entry, so both surfaces record the same shape.
func CallerText(s string) string {
	return alertmanager.CleanText(s, MaxCallerFieldRunes)
}

// Log writes one audit record at Info through the application logger.
func Log(logger *slog.Logger, e Entry) {
	if logger == nil {
		logger = slog.Default()
	}
	message := "audit: silence created"
	if e.Event == EventDeleted {
		message = "audit: silence deleted"
	}
	logger.Info(message,
		"audit", true,
		"event", e.Event,
		"source", e.Source,
		"target", e.Target,
		"silence_id", e.SilenceID,
		"matchers", FormatMatchers(e.Matchers),
		"created_by", e.CreatedBy,
		"comment", e.Comment,
		"subject", e.Subject,
		"remote", RemoteHost(e.Remote),
		"result", e.Result,
	)
}

// FormatMatchers renders matchers as one string of name operator value pairs
// joined with ", ", in the order given, with Alertmanager's operators: "="
// and "=~" by default, and the negated "!=" and "!~" when the matcher
// carried isEqual false (Alertmanager's own answers set it; a request
// matcher without isEqual renders as an equality). It is the same notation
// the Alertmanager filter syntax uses, so the audit record can be pasted
// back into an API call.
func FormatMatchers(matchers []alertmanager.Matcher) string {
	if len(matchers) == 0 {
		return ""
	}
	parts := make([]string, 0, len(matchers))
	for _, m := range matchers {
		operator := "="
		if m.IsRegex {
			operator = "=~"
		}
		if m.IsEqual != nil && !*m.IsEqual {
			if m.IsRegex {
				operator = "!~"
			} else {
				operator = "!="
			}
		}
		parts = append(parts, m.Name+operator+m.Value)
	}
	out := parts[0]
	for _, p := range parts[1:] {
		out += ", " + p
	}
	return out
}

// RemoteHost strips the port from an address, so audit records identify the
// request source by host only. An address without a parseable host:port
// shape is kept as it is.
func RemoteHost(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}
