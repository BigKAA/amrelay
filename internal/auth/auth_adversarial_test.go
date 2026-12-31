// Adversarial tests for the authentication middleware: credential pairs that
// collide in length but differ in the last byte, a password that is a prefix
// of another user's password, UTF-8 credentials, hostile header shapes
// (tab separator, non-UTF-8 Basic payload), concurrent authentication under
// the race detector and the anonymity of the 401 answer.
package auth

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/BigKAA/amrelay/internal/config"
)

// sameLengthUsers returns two users whose passwords have the same length and
// differ only in the last byte: the classic shape of a timing side-channel
// guess.
func sameLengthUsers() []config.User {
	return []config.User{
		{Username: "alice", Password: "aaaaaaaaaa"},
		{Username: "bob", Password: "aaaaaaaaab"},
	}
}

// TestBasicSameLengthPasswordsDifferLastByte pins that a password differing
// from the right one only in the last byte is rejected for every user, while
// both correct pairs authenticate. Same-length credentials exercise the
// folded constant-time comparison where a naive early-exit loop would be
// most observable.
func TestBasicSameLengthPasswordsDifferLastByte(t *testing.T) {
	a := newAuthenticator(t, config.Auth{Type: "basic", Users: sameLengthUsers()})

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	cases := []struct {
		username string
		password string
		wantOK   bool
		wantSub  string
	}{
		{username: "alice", password: "aaaaaaaaaa", wantOK: true, wantSub: "alice"},
		{username: "bob", password: "aaaaaaaaab", wantOK: true, wantSub: "bob"},
		{username: "alice", password: "aaaaaaaaab", wantOK: false}, // last byte of the other user
		{username: "bob", password: "aaaaaaaaaa", wantOK: false},
		{username: "alice", password: "aaaaaaaaac", wantOK: false}, // same length, no user
		{username: "bob", password: "aaaaaaaaaX", wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.username+"/"+tc.password, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", basicHeader(tc.username, tc.password))
			rec := httptest.NewRecorder()
			wrapped.ServeHTTP(rec, req)

			if tc.wantOK {
				if rec.Code != http.StatusOK || !hasSubject || subject != tc.wantSub {
					t.Errorf("valid pair = (%d, subject %q), want 200 as %q", rec.Code, subject, tc.wantSub)
				}
				return
			}
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("wrong-last-byte pair = %d, want 401", rec.Code)
			}
			if got := rec.Body.String(); got != unauthorizedBody {
				t.Errorf("body = %q, want the fixed unauthorized envelope", got)
			}
		})
	}
}

// TestBearerSameLengthTokensDifferLastByte pins the same discipline for
// bearer tokens.
func TestBearerSameLengthTokensDifferLastByte(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type:   "bearer",
		Tokens: []string{"token-AAAAAA", "token-AAAAAB"},
	})

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	for _, tc := range []struct {
		token  string
		wantOK bool
	}{
		{token: "token-AAAAAA", wantOK: true},
		{token: "token-AAAAAB", wantOK: true},
		{token: "token-AAAAAC", wantOK: false},  // same length, last byte off
		{token: "token-AAAAA", wantOK: false},   // one byte short
		{token: "token-AAAAAAA", wantOK: false}, // one byte long
	} {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		wrapped.ServeHTTP(rec, req)

		if tc.wantOK {
			if rec.Code != http.StatusOK || !hasSubject {
				t.Errorf("valid token = (%d, subject present %v), want 200", rec.Code, hasSubject)
			}
			continue
		}
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("token %q = %d, want 401", tc.token, rec.Code)
		}
	}
}

// TestBasicPasswordPrefixOfAnotherUsersPassword pins that a short password
// accepted for one user is rejected when presented as another user's
// credentials, and that extending the short password also fails for the
// first user: the username-password pair must match as a whole.
func TestBasicPasswordPrefixOfAnotherUsersPassword(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type: "basic",
		Users: []config.User{
			{Username: "alice", Password: "short-pw"},
			{Username: "bob", Password: "short-pw-longer"},
		},
	})

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	cases := []struct {
		username string
		password string
		wantOK   bool
		wantSub  string
	}{
		{username: "alice", password: "short-pw", wantOK: true, wantSub: "alice"},
		{username: "bob", password: "short-pw-longer", wantOK: true, wantSub: "bob"},
		{username: "bob", password: "short-pw", wantOK: false},          // prefix of bob's password
		{username: "alice", password: "short-pw-longer", wantOK: false}, // bob's password, alice's name
		{username: "alice", password: "short-pw-long", wantOK: false},   // extended beyond bob's
	}
	for _, tc := range cases {
		t.Run(tc.username+"/"+tc.password, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", basicHeader(tc.username, tc.password))
			rec := httptest.NewRecorder()
			wrapped.ServeHTTP(rec, req)

			if tc.wantOK {
				if rec.Code != http.StatusOK || !hasSubject || subject != tc.wantSub {
					t.Errorf("valid pair = (%d, subject %q), want 200 as %q", rec.Code, subject, tc.wantSub)
				}
				return
			}
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("prefix pair = %d, want 401", rec.Code)
			}
		})
	}
}

// TestUTF8Credentials pins that multi-byte UTF-8 usernames and passwords
// authenticate and that the subject keeps the original name (no mangling
// through the digest comparison).
func TestUTF8Credentials(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "ivan", Password: "parol-2026"}},
	})

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", basicHeader("ivan", "parol-2026"))
	rec := httptest.NewRecorder()
	wrapped.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("UTF-8 credentials = %d, want 200", rec.Code)
	}
	if !hasSubject || subject != "ivan" {
		t.Errorf("subject = %q (present %v), want the configured name", subject, hasSubject)
	}

	// The same bytes with one wrong multi-byte rune must fail.
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", basicHeader("ivan", "parol-2027"))
	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong UTF-8 password = %d, want 401", rec.Code)
	}
}

// TestAuthorizationHeaderHostileShapes covers separator and payload shapes
// the split must reject: a tab instead of the space, a Basic payload whose
// decoded bytes are not valid UTF-8, and a header carrying a newline-safe
// base64 payload that decodes to something without a colon.
func TestAuthorizationHeaderHostileShapes(t *testing.T) {
	a := newAuthenticator(t, config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "alice", Password: "pw"}},
	})

	var subject string
	var hasSubject bool
	wrapped := a.Wrap(newDownstream(&subject, &hasSubject))

	validCreds := base64.StdEncoding.EncodeToString([]byte("alice:pw"))
	tabHeader := "Basic\t" + validCreds
	// Non-UTF-8 byte sequence inside the Basic payload: the decoded bytes
	// are 0xFF 0xFE "x:p", which must not match any user and must not panic.
	nonUTF8 := base64.StdEncoding.EncodeToString([]byte{0xFF, 0xFE, 'x', ':', 'p', 'w'})

	for _, tc := range []struct {
		name   string
		header string
	}{
		{name: "tab instead of space", header: tabHeader},
		{name: "non-UTF-8 basic payload", header: "Basic " + nonUTF8},
		{name: "space instead of colon in payload", header: "Basic " + base64.StdEncoding.EncodeToString([]byte("alice pw"))},
		{name: "binary payload", header: "Basic " + base64.StdEncoding.EncodeToString([]byte{0x00, 0x01, 0x02})},
		{name: "payload with leading zero byte", header: "Basic " + base64.StdEncoding.EncodeToString([]byte{0x00, 'a', ':', 'b'})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", tc.header)
			rec := httptest.NewRecorder()
			wrapped.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Body.String(); got != unauthorizedBody {
				t.Errorf("body = %q, want the fixed unauthorized envelope", got)
			}
			if hasSubject {
				t.Errorf("a rejected hostile header produced subject %q", subject)
			}
		})
	}
}

// TestConcurrentAuthentication drives one wrapped handler from 20 goroutines
// with mixed valid and invalid credentials: every answer must match its
// credentials, and the race detector guards the shared authenticator state.
func TestConcurrentAuthentication(t *testing.T) {
	a := newAuthenticator(t, config.Auth{Type: "basic", Users: sameLengthUsers()})
	wrapped := a.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, ok := Subject(r.Context())
		if !ok || name == "" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(name))
	}))

	const goroutines = 20
	cases := []struct {
		username string
		password string
		wantOK   bool
		wantSub  string
	}{
		{username: "alice", password: "aaaaaaaaaa", wantOK: true, wantSub: "alice"},
		{username: "bob", password: "aaaaaaaaab", wantOK: true, wantSub: "bob"},
		{username: "alice", password: "aaaaaaaaab", wantOK: false},
		{username: "bob", password: "aaaaaaaaaa", wantOK: false},
		{username: "carol", password: "aaaaaaaaaa", wantOK: false},
	}

	var wg sync.WaitGroup
	errs := make([]error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				tc := cases[(g+i)%len(cases)]
				req := httptest.NewRequest(http.MethodGet, "/", nil)
				req.Header.Set("Authorization", basicHeader(tc.username, tc.password))
				rec := httptest.NewRecorder()
				wrapped.ServeHTTP(rec, req)

				if tc.wantOK {
					if rec.Code != http.StatusOK || rec.Body.String() != tc.wantSub {
						errs[g] = fmt.Errorf("valid pair %s: (%d, %q)", tc.username, rec.Code, rec.Body.String())
						return
					}
					continue
				}
				if rec.Code != http.StatusUnauthorized {
					errs[g] = fmt.Errorf("invalid pair %s: code %d", tc.username, rec.Code)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

// TestUnauthorizedBodyNeverNamesUserOrScheme pins the anonymity contract of
// the 401 answer and its log record: neither the presented username, nor the
// presented scheme, nor the header value may appear in the body or in the
// failure log, whatever shape the failing request had.
func TestUnauthorizedBodyNeverNamesUserOrScheme(t *testing.T) {
	cases := []struct {
		name   string
		header string
		absent []string // substrings that must not appear in body or log
	}{
		{
			name:   "basic wrong password",
			header: basicHeader("alice", "guessed"),
			absent: []string{"alice", "guessed"},
		},
		{
			name:   "bearer scheme on a basic server",
			header: "Bearer " + base64.StdEncoding.EncodeToString([]byte("alice:pw")),
			absent: []string{"alice", "Bearer"},
		},
		{
			name:   "unknown user",
			header: basicHeader("mallory", "pw"),
			absent: []string{"mallory"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf, restore := captureLogs(t)
			defer restore()

			a := newAuthenticator(t, config.Auth{
				Type:  "basic",
				Users: []config.User{{Username: "alice", Password: "pw"}},
			})
			var subject string
			var hasSubject bool
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", tc.header)
			rec := httptest.NewRecorder()
			a.Wrap(newDownstream(&subject, &hasSubject)).ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			body := rec.Body.String()
			out := buf.String()
			if body != unauthorizedBody {
				t.Errorf("body = %q, want the fixed envelope %q", body, unauthorizedBody)
			}
			for _, fragment := range tc.absent {
				if strings.Contains(body, fragment) {
					t.Errorf("the 401 body names %q", fragment)
				}
				if strings.Contains(out, fragment) {
					t.Errorf("the failure log names %q:\n%s", fragment, out)
				}
			}
			if strings.Contains(out, tc.header) {
				t.Errorf("the failure log echoes the Authorization header:\n%s", out)
			}
		})
	}
}
