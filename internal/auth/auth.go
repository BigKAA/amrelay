// Package auth provides the authentication middleware of the main API
// server: basic auth over a configured user list or bearer auth over a
// configured token list. The telemetry server has no authentication by
// design and never uses this package.
//
// Comparisons run over SHA-256 digests with crypto/subtle and visit every
// configured credential without early exit, so neither the position of the
// matching user nor the failing part of a credential is observable through
// request timing. The middleware never logs the Authorization header or any
// secret: failures are recorded at Debug with the remote address, the
// configured scheme and a fixed reason word only, through slog.Default()
// (runServe installs the redacting application logger there).
package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/BigKAA/amrelay/internal/config"
)

// Authenticator types as configured by api.auth.type. Exported so callers
// outside the package name the types instead of repeating string literals.
const (
	TypeNone   = "none"
	TypeBasic  = "basic"
	TypeBearer = "bearer"
)

// subjectBearer is the subject of bearer-token requests: tokens carry no
// name, so the audit context gets the scheme as the actor.
const subjectBearer = "bearer"

// challengeRealm is the protection realm of the WWW-Authenticate challenge.
const challengeRealm = "amrelay"

// Authenticator guards the main API server with basic or bearer
// authentication built from the validated api.auth configuration. Credentials
// are stored hashed: only the comparison digests and, for basic users, the
// usernames (not secrets; they are the audit subjects) are kept.
type Authenticator struct {
	kind   string              // "none", "basic" or "bearer"
	users  []basicUser         // hashed credentials of the basic type
	tokens [][sha256.Size]byte // hashed tokens of the bearer type
}

// basicUser is one configured basic auth user: the SHA-256 digests used by
// the constant-time comparison and the username used as the subject.
type basicUser struct {
	usernameHash [sha256.Size]byte
	passwordHash [sha256.Size]byte
	username     string
}

// New builds the authenticator from the api.auth configuration. The empty
// type and "none" produce a disabled pass-through authenticator; "basic" and
// "bearer" hash the configured credentials for the constant-time
// comparisons. The only error is an unknown type: configuration validation
// already rejects it, but the constructor stays total so a hand-built
// configuration cannot silently serve unauthenticated.
func New(cfg config.Auth) (*Authenticator, error) {
	switch cfg.Type {
	case "", TypeNone:
		return &Authenticator{kind: TypeNone}, nil
	case TypeBasic:
		users := make([]basicUser, 0, len(cfg.Users))
		for _, u := range cfg.Users {
			users = append(users, basicUser{
				usernameHash: sha256.Sum256([]byte(u.Username)),
				passwordHash: sha256.Sum256([]byte(u.Password)),
				username:     u.Username,
			})
		}
		return &Authenticator{kind: TypeBasic, users: users}, nil
	case TypeBearer:
		tokens := make([][sha256.Size]byte, 0, len(cfg.Tokens))
		for _, t := range cfg.Tokens {
			tokens = append(tokens, sha256.Sum256([]byte(t)))
		}
		return &Authenticator{kind: TypeBearer, tokens: tokens}, nil
	default:
		return nil, fmt.Errorf("unknown api.auth type %q", cfg.Type)
	}
}

// Enabled reports whether the authenticator checks credentials. The
// pass-through authenticator (type none) is disabled: wiring uses it to
// decide between an authenticated and an unauthenticated server.
func (a *Authenticator) Enabled() bool { return a.kind != TypeNone }

// Wrap wraps next with the authentication check, so every route registered
// on the wrapped handler sits behind it. The disabled authenticator returns
// next unchanged and requests pass through untouched.
func (a *Authenticator) Wrap(next http.Handler) http.Handler {
	if !a.Enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		subject, ok := a.authenticate(r)
		if !ok {
			a.reject(w)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithSubject(r.Context(), subject)))
	})
}

// authenticate checks the Authorization header and returns the subject: the
// username for basic, the fixed word "bearer" for tokens. A failed check is
// logged at Debug and answered by the caller.
func (a *Authenticator) authenticate(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	if header == "" {
		a.logFailure(r, "missing")
		return "", false
	}
	scheme, credentials, ok := splitAuthHeader(header)
	if !ok {
		a.logFailure(r, "malformed")
		return "", false
	}

	switch a.kind {
	case TypeBasic:
		if !strings.EqualFold(scheme, TypeBasic) {
			a.logFailure(r, "malformed")
			return "", false
		}
		username, password, err := decodeBasicCredentials(credentials)
		if err != nil {
			a.logFailure(r, "malformed")
			return "", false
		}
		if name, matched := a.matchBasic(username, password); matched {
			return name, true
		}
	case TypeBearer:
		if !strings.EqualFold(scheme, TypeBearer) {
			a.logFailure(r, "malformed")
			return "", false
		}
		if a.matchToken(credentials) {
			return subjectBearer, true
		}
	}

	a.logFailure(r, "rejected")
	return "", false
}

// splitAuthHeader splits "Scheme credentials" into its two parts: exactly
// one space separates them and the credentials carry no surrounding
// whitespace. The scheme case is preserved; comparisons are case-insensitive.
func splitAuthHeader(header string) (scheme, credentials string, ok bool) {
	scheme, credentials, found := strings.Cut(header, " ")
	if !found || scheme == "" || credentials == "" {
		return "", "", false
	}
	// Exactly one space: padding around the credentials is a malformed
	// header, not a credential.
	if credentials[0] == ' ' || credentials[len(credentials)-1] == ' ' {
		return "", "", false
	}
	return scheme, credentials, true
}

// decodeBasicCredentials decodes the base64 "username:password" pair of the
// Basic scheme. An empty username or password is a failure: configuration
// validation rejects empty credentials, so a header carrying them can never
// match.
func decodeBasicCredentials(credentials string) (string, string, error) {
	decoded, err := base64.StdEncoding.DecodeString(credentials)
	if err != nil {
		return "", "", fmt.Errorf("credentials are not valid base64: %w", err)
	}
	username, password, found := strings.Cut(string(decoded), ":")
	if !found || username == "" || password == "" {
		return "", "", fmt.Errorf("credentials must decode to username:password with both parts non-empty")
	}
	return username, password, nil
}

// matchBasic compares the presented credentials against every configured
// user without early exit: both parts are hashed and every digest pair is
// compared with a constant-time comparison whose result is folded into the
// verdict, so neither the position of the matching user nor the failing part
// of the credential is observable through timing. Duplicate usernames are
// rejected by configuration validation, so at most one user matches and the
// subject is that user's name; the assignment depends on the constant-time
// comparison results but cannot change the folded verdict.
func (a *Authenticator) matchBasic(username, password string) (string, bool) {
	usernameDigest := sha256.Sum256([]byte(username))
	passwordDigest := sha256.Sum256([]byte(password))
	matched := 0
	subject := ""
	for i := range a.users {
		u := &a.users[i]
		usernameEqual := subtle.ConstantTimeCompare(usernameDigest[:], u.usernameHash[:])
		passwordEqual := subtle.ConstantTimeCompare(passwordDigest[:], u.passwordHash[:])
		userMatched := usernameEqual & passwordEqual
		matched |= userMatched
		if userMatched == 1 {
			subject = u.username
		}
	}
	return subject, matched == 1
}

// matchToken compares the presented token against every configured token
// with the same folded constant-time discipline as matchBasic: the loop
// visits all tokens and no token can short-circuit the others.
func (a *Authenticator) matchToken(token string) bool {
	tokenDigest := sha256.Sum256([]byte(token))
	matched := 0
	for i := range a.tokens {
		matched |= subtle.ConstantTimeCompare(tokenDigest[:], a.tokens[i][:])
	}
	return matched == 1
}

// reject answers 401 with the challenge header of the configured scheme and
// the Prometheus-style JSON error envelope the /api/v1 endpoints share. The
// Authorization value and the credentials never reach the response; the
// failure itself is logged by authenticate with a fixed reason word only.
func (a *Authenticator) reject(w http.ResponseWriter) {
	challenge := "Basic"
	if a.kind == TypeBearer {
		challenge = "Bearer"
	}
	w.Header().Set("WWW-Authenticate", challenge+` realm="`+challengeRealm+`"`)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	body, _ := json.Marshal(authError{Status: "error", ErrorType: "unauthorized", Error: "authentication required"})
	_, _ = w.Write(body)
}

// authError is the Prometheus API-style error envelope of the auth answers.
type authError struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// logFailure records a rejected request at Debug through slog.Default(). The
// record carries the remote address, the configured scheme and a fixed
// reason word; the header value and the credentials never enter the log.
func (a *Authenticator) logFailure(r *http.Request, reason string) {
	slog.Debug("auth failed", "remote", r.RemoteAddr, "scheme", a.kind, "reason", reason)
}

// subjectKey is the private context key of the authenticated subject, so
// other packages cannot construct collisions.
type subjectKey struct{}

// WithSubject returns a copy of ctx carrying the authenticated subject. The
// middleware sets it on success; the silence audit log of the facade reads
// it through Subject.
func WithSubject(ctx context.Context, subject string) context.Context {
	return context.WithValue(ctx, subjectKey{}, subject)
}

// Subject returns the authenticated subject of the request and whether one
// is present.
func Subject(ctx context.Context) (string, bool) {
	subject, ok := ctx.Value(subjectKey{}).(string)
	return subject, ok
}
