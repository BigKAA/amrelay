// Tests for the audit record: the attribute shape of a created and a
// deleted record, the matcher rendering, and the remote host extraction.
package audit

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// captureLogger collects the JSON records written through slog.
func captureLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(buf, nil))
	return logger, buf
}

func TestLogCreatedRecord(t *testing.T) {
	logger, buf := captureLogger()
	Log(logger, Entry{
		Source:    SourceAPI,
		Event:     EventCreated,
		Target:    "billing",
		SilenceID: "sil-abc",
		Matchers:  []alertmanager.Matcher{{Name: "alertname", Value: "DiskFull"}, {Name: "team", Value: "ops"}},
		CreatedBy: "ops",
		Comment:   "planned maintenance",
		Subject:   "ops-user",
		Remote:    "10.0.0.7",
		Result:    ResultCreated,
	})

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("record is not valid JSON: %v", err)
	}
	want := map[string]any{
		"audit":      true,
		"event":      "silence_created",
		"source":     "api",
		"target":     "billing",
		"silence_id": "sil-abc",
		"matchers":   "alertname=DiskFull, team=ops",
		"created_by": "ops",
		"comment":    "planned maintenance",
		"subject":    "ops-user",
		"remote":     "10.0.0.7",
		"result":     "created",
	}
	for key, value := range want {
		if record[key] != value {
			t.Errorf("attribute %q = %v, want %v", key, record[key], value)
		}
	}
}

func TestLogDeletedRecordAndDefaults(t *testing.T) {
	logger, buf := captureLogger()
	Log(logger, Entry{
		Source: SourceFacade,
		Event:  EventDeleted,
		Target: "billing",
		Remote: "proxy.example:51234",
		Result: ResultAlreadyAbsent,
	})

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("record is not valid JSON: %v", err)
	}
	if record["msg"] != "audit: silence deleted" {
		t.Errorf("message = %v, want the deleted wording", record["msg"])
	}
	if record["event"] != "silence_deleted" || record["source"] != "facade" || record["result"] != "already_absent" {
		t.Errorf("attributes = %+v, want the deleted facade record", record)
	}
	if record["remote"] != "proxy.example" {
		t.Errorf("remote = %v, want the host without the port", record["remote"])
	}
	// Every attribute is present even when empty, so records share one shape.
	for _, key := range []string{"silence_id", "matchers", "created_by", "comment", "subject"} {
		if _, ok := record[key]; !ok {
			t.Errorf("attribute %q missing on a sparse record", key)
		}
	}
}

func TestFormatMatchers(t *testing.T) {
	isEqualTrue := true
	isEqualFalse := false
	tests := []struct {
		name     string
		matchers []alertmanager.Matcher
		want     string
	}{
		{name: "nil", matchers: nil, want: ""},
		{name: "one equality", matchers: []alertmanager.Matcher{{Name: "alertname", Value: "DiskFull"}}, want: "alertname=DiskFull"},
		{name: "equality with isEqual true", matchers: []alertmanager.Matcher{{Name: "alertname", Value: "DiskFull", IsEqual: &isEqualTrue}}, want: "alertname=DiskFull"},
		{name: "not equal", matchers: []alertmanager.Matcher{{Name: "env", Value: "staging", IsEqual: &isEqualFalse}}, want: "env!=staging"},
		{
			name: "regex marker",
			matchers: []alertmanager.Matcher{
				{Name: "alertname", Value: "Disk.*", IsRegex: true},
				{Name: "team", Value: "ops"},
			},
			want: "alertname=~Disk.*, team=ops",
		},
		{
			name: "not regex marker",
			matchers: []alertmanager.Matcher{
				{Name: "alertname", Value: "Disk.*", IsRegex: true, IsEqual: &isEqualFalse},
				{Name: "team", Value: "ops", IsEqual: &isEqualTrue},
			},
			want: "alertname!~Disk.*, team=ops",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatMatchers(tt.matchers); got != tt.want {
				t.Errorf("FormatMatchers() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRemoteHost(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want string
	}{
		{name: "host with port", addr: "10.0.0.7:51234", want: "10.0.0.7"},
		{name: "ipv6 with port", addr: "[::1]:8080", want: "::1"},
		{name: "bare host", addr: "proxy.example", want: "proxy.example"},
		{name: "empty", addr: "", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := RemoteHost(tt.addr); got != tt.want {
				t.Errorf("RemoteHost(%q) = %q, want %q", tt.addr, got, tt.want)
			}
		})
	}
}

// CallerText bounds the caller-supplied fields: 10,000 runes arrive capped
// at 500, control characters are stripped, and a short text passes through.
func TestCallerTextBoundsCallerFields(t *testing.T) {
	if got := CallerText(strings.Repeat("x", 10_000)); utf8.RuneCountInString(got) != MaxCallerFieldRunes {
		t.Errorf("CallerText kept %d runes, want %d", utf8.RuneCountInString(got), MaxCallerFieldRunes)
	}
	if got := CallerText("ops\x07\x01user"); got != "opsuser" {
		t.Errorf("CallerText kept control characters: %q", got)
	}
	if got := CallerText("oncall"); got != "oncall" {
		t.Errorf("CallerText changed a short field: %q", got)
	}
}
