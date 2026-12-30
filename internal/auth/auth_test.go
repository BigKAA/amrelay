// Tests for the authentication middleware: pass-through of the disabled
// type, table-driven basic and bearer cases, the folded comparison over all
// configured credentials, the context subject, the guarded mux routes and
// the secret-free failure logging.
package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/BigKAA/amrelay/internal/config"
)

// unauthorizedBody is the exact JSON error envelope of every failure answer.
const unauthorizedBody = `{"status":"error","errorType":"unauthorized","error":"authentication required"}`

// basicChallenge and bearerChallenge are the exact WWW-Authenticate values.
const (
	basicChallenge  = `Basic realm="amrelay"`  //nolint:gosec // challenge header, not a credential
	bearerChallenge = `Bearer realm="amrelay"` //nolint:gosec // challenge header, not a credential
)

// syncBuffer is a thread-safe buffer for log output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs replaces the default slog logger with a Debug-level one
// writing into a buffer and returns the buffer plus a restore function.
func captureLogs(t *testing.T) (*syncBuffer, func()) {
	t.Helper()
	buf := &syncBuffer{}
	saved := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return buf, func() { slog.SetDefault(saved) }
}

// newAuthenticator builds an authenticator, failing the test on error.
func newAuthenticator(t *testing.T, cfg config.Auth) *Authenticator {
	t.Helper()
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	return a
}

// basicHeader renders an Authorization header with the Basic scheme.
func basicHeader(username, password string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
}

// newDownstream returns a handler that records the subject of the request
// context and answers 200.
func newDownstream(subject *string, hasSubject *bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*subject, *hasSubject = Subject(r.Context())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
}

func TestNewRejectsUnknownType(t *testing.T) {
	a, err := New(config.Auth{Type: "digest"})
	if err == nil {
		t.Fatal("New accepted an unknown auth type")
	}
	if a != nil {
		t.Errorf("New returned an authenticator %v alongside an error", a)
	}
	if !strings.Contains(err.Error(), "digest") {
		t.Errorf("error %q does not name the unknown type", err.Error())
	}
}

// TestNonePassesRequestsThroughUntouched checks that the disabled
// authenticator (empty type and "none") forwards requests untouched: method,
// headers, query and body survive, the context carries no subject and
// Enabled stays false.
func TestNonePassesRequestsThroughUntouched(t *testing.T) {
	for _, kind := range []string{"", "none"} {
		t.Run("type "+kind, func(t *testing.T) {
			a := newAuthenticator(t, config.Auth{Type: kind})
			if a.Enabled() {
				t.Fatal("the none authenticator must be disabled")
			}

			var gotMethod, gotHeader, gotQuery, gotBody string
			var hasSubject bool
			downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotMethod = r.Method
				gotHeader = r.Header.Get("X-Probe")
				gotQuery = r.URL.RawQuery
				body, _ := io.ReadAll(r.Body)
				gotBody = string(body)
				_, hasSubject = Subject(r.Context())
				w.WriteHeader(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodPost, "/anything?watch=1", strings.NewReader("payload"))
			req.Header.Set("X-Probe", "probe-value")
			req.Header.Set("Authorization", basicHeader("alice", "pw"))
			rec := httptest.NewRecorder()

			a.Wrap(downstream).ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, want 200 for a pass-through request", rec.Code)
			}
			if gotMethod != http.MethodPost || gotHeader != "probe-value" || gotQuery != "watch=1" || gotBody != "payload" {
				t.Errorf("request did not pass through untouched: method=%s probe=%s query=%s body=%q",
					gotMethod, gotHeader, gotQuery, gotBody)
			}
			if hasSubject {
				t.Error("the pass-through context carries a subject")
			}
		})
	}
}

func TestBasicAuth(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type: "basic",
		Users: []config.User{
			{Username: "alice", Password: "pw-alice"},
			{Username: "bob", Password: "pw-bob"},
		},
	})
	if !a.Enabled() {
		t.Fatal("the basic authenticator must be enabled")
	}

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	validAlice := basicHeader("alice", "pw-alice")
	cases := []struct {
		name    string
		header  string
		wantOK  bool
		wantSub string
	}{
		{name: "first user", header: validAlice, wantOK: true, wantSub: "alice"},
		{name: "second user matches", header: basicHeader("bob", "pw-bob"), wantOK: true, wantSub: "bob"},
		{name: "wrong password", header: basicHeader("alice", "nope"), wantOK: false},
		{name: "unknown user", header: basicHeader("carol", "pw-alice"), wantOK: false},
		{name: "user with the password of another user", header: basicHeader("alice", "pw-bob"), wantOK: false},
		{name: "empty password", header: basicHeader("alice", ""), wantOK: false},
		{name: "empty username", header: basicHeader("", "pw-alice"), wantOK: false},
		{name: "empty username and password", header: basicHeader("", ""), wantOK: false},
		{name: "malformed base64", header: "Basic @@@not-base64@@@", wantOK: false},
		{name: "credentials without a colon", header: "Basic " + base64.StdEncoding.EncodeToString([]byte("alice")), wantOK: false},
		{name: "lowercase scheme", header: "basic " + validAlice[len("Basic "):], wantOK: true, wantSub: "alice"},
		{name: "uppercase scheme", header: "BASIC " + validAlice[len("Basic "):], wantOK: true, wantSub: "alice"},
		{name: "double space", header: "Basic  " + validAlice[len("Basic "):], wantOK: false},
		{name: "trailing space", header: validAlice + " ", wantOK: false},
		{name: "scheme only", header: "Basic", wantOK: false},
		{name: "bearer credentials on a basic server", header: "Bearer " + validAlice[len("Basic "):], wantOK: false},
		{name: "missing header", header: "", wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/silences", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()

			wrapped.ServeHTTP(rec, req)

			if tc.wantOK {
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rec.Code)
				}
				if !hasSubject || subject != tc.wantSub {
					t.Errorf("subject = %q (present %v), want %q", subject, hasSubject, tc.wantSub)
				}
				if got := rec.Header().Get("WWW-Authenticate"); got != "" {
					t.Errorf("WWW-Authenticate = %q on success, want none", got)
				}
				return
			}
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != basicChallenge {
				t.Errorf("WWW-Authenticate = %q, want %q", got, basicChallenge)
			}
			if got := rec.Body.String(); got != unauthorizedBody {
				t.Errorf("body = %q, want %q", got, unauthorizedBody)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
		})
	}
}

// TestBasicMatchVisitsEveryUser pins the folded comparison of matchBasic:
// with a known user order every position matches, a user never short-circuits
// the others and no user with a matching username but wrong password leaks a
// verdict.
func TestBasicMatchVisitsEveryUser(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type: "basic",
		Users: []config.User{
			{Username: "alice", Password: "pw-a"},
			{Username: "bob", Password: "pw-b"},
			{Username: "carol", Password: "pw-c"},
		},
	})
	cases := []struct {
		username string
		password string
		wantSub  string
		wantOK   bool
	}{
		{username: "alice", password: "pw-a", wantSub: "alice", wantOK: true},
		{username: "bob", password: "pw-b", wantSub: "bob", wantOK: true},
		{username: "carol", password: "pw-c", wantSub: "carol", wantOK: true},
		{username: "alice", password: "pw-b", wantSub: "", wantOK: false}, // username of user 1, password of user 2
		{username: "bob", password: "nope", wantSub: "", wantOK: false},
		{username: "dave", password: "pw-a", wantSub: "", wantOK: false},
		{username: "", password: "", wantSub: "", wantOK: false},
	}
	for _, tc := range cases {
		gotSub, ok := a.matchBasic(tc.username, tc.password)
		if ok != tc.wantOK || gotSub != tc.wantSub {
			t.Errorf("matchBasic(%q, %q) = (%q, %v), want (%q, %v)",
				tc.username, tc.password, gotSub, ok, tc.wantSub, tc.wantOK)
		}
	}
}

func TestBearerAuth(t *testing.T) {
	a := newAuthenticator(t, config.Auth{Type: "bearer", Tokens: []string{"tok-one", "tok-two"}})
	if !a.Enabled() {
		t.Fatal("the bearer authenticator must be enabled")
	}

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	cases := []struct {
		name   string
		header string
		wantOK bool
	}{
		{name: "first token", header: "Bearer tok-one", wantOK: true},
		{name: "second token", header: "Bearer tok-two", wantOK: true},
		{name: "lowercase scheme", header: "bearer tok-one", wantOK: true},
		{name: "uppercase scheme", header: "BEARER tok-two", wantOK: true},
		{name: "wrong token", header: "Bearer tok-three", wantOK: false},
		{name: "prefix of a token", header: "Bearer tok", wantOK: false},
		{name: "double space", header: "Bearer  tok-one", wantOK: false},
		{name: "trailing space", header: "Bearer tok-one ", wantOK: false},
		{name: "empty token", header: "Bearer ", wantOK: false},
		{name: "scheme only", header: "Bearer", wantOK: false},
		{name: "basic credentials on a bearer server", header: "Basic dXNlcjpwYXNz", wantOK: false},
		{name: "missing header", header: "", wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/silences", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()

			wrapped.ServeHTTP(rec, req)

			if tc.wantOK {
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rec.Code)
				}
				if !hasSubject || subject != subjectBearer {
					t.Errorf("subject = %q (present %v), want %q", subject, hasSubject, subjectBearer)
				}
				return
			}
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != bearerChallenge {
				t.Errorf("WWW-Authenticate = %q, want %q", got, bearerChallenge)
			}
			if got := rec.Body.String(); got != unauthorizedBody {
				t.Errorf("body = %q, want %q", got, unauthorizedBody)
			}
		})
	}
}

// TestBearerMatchVisitsEveryToken pins the folded comparison of matchToken:
// every position matches and the loop never short-circuits.
func TestBearerMatchVisitsEveryToken(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type:   "bearer",
		Tokens: []string{"tok-one", "tok-two", "tok-three"},
	})
	cases := []struct {
		token  string
		wantOK bool
	}{
		{token: "tok-one", wantOK: true},
		{token: "tok-two", wantOK: true},
		{token: "tok-three", wantOK: true},
		{token: "tok-four", wantOK: false},
		{token: "tok", wantOK: false},
		{token: "", wantOK: false},
	}
	for _, tc := range cases {
		if ok := a.matchToken(tc.token); ok != tc.wantOK {
			t.Errorf("matchToken(%q) = %v, want %v", tc.token, ok, tc.wantOK)
		}
	}
}

func TestSubjectContext(t *testing.T) {
	if _, ok := Subject(context.Background()); ok {
		t.Error("a plain context carries a subject")
	}
	ctx := WithSubject(context.Background(), "alice")
	got, ok := Subject(ctx)
	if !ok || got != "alice" {
		t.Errorf("Subject = (%q, %v), want (alice, true)", got, ok)
	}
}

// TestWrapGuardsEveryRouteOfTheMux checks that a wrapped mux guards every
// registered route: both routes answer 401 without credentials and 200 with
// them.
func TestWrapGuardsEveryRouteOfTheMux(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "ops", Password: "pw"}},
	})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /first", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /second", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	srv := httptest.NewServer(a.Wrap(mux))
	t.Cleanup(srv.Close)

	client := srv.Client()
	for _, path := range []string{"/first", "/second"} {
		resp, err := client.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s without credentials = %d, want 401", path, resp.StatusCode)
		}

		req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", basicHeader("ops", "pw"))
		resp, err = client.Do(req)
		if err != nil {
			t.Fatalf("GET %s with credentials: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s with credentials = %d, want 200", path, resp.StatusCode)
		}
	}
}

// TestFailuresNeverEchoCredentials checks that neither the Authorization
// header value nor the configured secret appears in the failure response or
// in the captured log records, and that the Debug record carries the remote
// address, the configured scheme and the fixed reason word only.
func TestFailuresNeverEchoCredentials(t *testing.T) {
	basicCfg := config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "alice", Password: "real-secret-pw"}},
	}
	cases := []struct {
		name    string
		cfg     config.Auth
		header  string
		secrets []string // must not appear in the body or the log
		reason  string
	}{
		{
			name:    "basic wrong password",
			cfg:     basicCfg,
			header:  basicHeader("alice", "guessed-pw"),
			secrets: []string{"guessed-pw", basicHeader("alice", "guessed-pw")},
			reason:  "rejected",
		},
		{
			name:    "basic missing header",
			cfg:     basicCfg,
			header:  "",
			secrets: []string{"real-secret-pw"},
			reason:  "missing",
		},
		{
			name:    "basic malformed header",
			cfg:     basicCfg,
			header:  "Basic not-base64-at-all",
			secrets: []string{"not-base64-at-all"},
			reason:  "malformed",
		},
		{
			name:    "bearer wrong token",
			cfg:     config.Auth{Type: "bearer", Tokens: []string{"real-secret-token"}},
			header:  "Bearer guessed-token",
			secrets: []string{"guessed-token", "Bearer guessed-token"},
			reason:  "rejected",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf, restore := captureLogs(t)
			defer restore()

			var subject string
			var hasSubject bool
			a := newAuthenticator(t, tc.cfg)

			req := httptest.NewRequest(http.MethodGet, "/api/v1/silences", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			a.Wrap(newDownstream(&subject, &hasSubject)).ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			body := rec.Body.String()
			out := buf.String()
			for _, secret := range tc.secrets {
				if strings.Contains(body, secret) {
					t.Errorf("the failure body echoes the secret %q", secret)
				}
				if strings.Contains(out, secret) {
					t.Errorf("the failure log echoes the secret %q:\n%s", secret, out)
				}
			}
			if tc.header != "" && strings.Contains(out, tc.header) {
				t.Errorf("the failure log echoes the Authorization header:\n%s", out)
			}
			for _, want := range []string{`msg="auth failed"`, "reason=" + tc.reason, "scheme=", "remote="} {
				if !strings.Contains(out, want) {
					t.Errorf("the failure log does not contain %q:\n%s", want, out)
				}
			}
		})
	}
}

// TestSuccessIsNotLogged checks that a successful authentication leaves no
// log record.
func TestSuccessIsNotLogged(t *testing.T) {
	buf, restore := captureLogs(t)
	defer restore()

	a := newAuthenticator(t, config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "alice", Password: "pw"}},
	})
	var subject string
	var hasSubject bool
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", basicHeader("alice", "pw"))
	rec := httptest.NewRecorder()
	a.Wrap(newDownstream(&subject, &hasSubject)).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if out := buf.String(); out != "" {
		t.Errorf("a successful authentication produced log records:\n%s", out)
	}
}
