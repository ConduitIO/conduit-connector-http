// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package httpcore

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
)

// Reason says why a request failed authentication. It is the only label an
// auth failure may carry in logs and metrics: never the presented value.
type Reason string

// The authentication failure reasons.
const (
	// ReasonMissing: a required header or client certificate is absent.
	ReasonMissing Reason = "missing"
	// ReasonFormat: the credential is present but malformed.
	ReasonFormat Reason = "format"
	// ReasonMismatch: the credential is well formed and wrong.
	ReasonMismatch Reason = "mismatch"
	// ReasonStale: the signature is valid but its timestamp is outside the
	// tolerance, in either direction (clock skew or a replay).
	ReasonStale Reason = "stale"
)

// AuthError is returned by every authenticator on failure. Its text contains
// only the Reason.
type AuthError struct {
	Reason Reason
}

// Error implements error.
func (e *AuthError) Error() string {
	return "http: request authentication failed: " + string(e.Reason)
}

// ReasonOf returns the Reason of an *AuthError in err's chain.
func ReasonOf(err error) (Reason, bool) {
	var ae *AuthError
	if errors.As(err, &ae) {
		return ae.Reason, true
	}
	return "", false
}

func authFail(r Reason) error { return &AuthError{Reason: r} }

// HeaderAuthenticator authenticates a request from its headers and TLS state
// alone, so it can run before any body byte is read.
type HeaderAuthenticator interface {
	AuthenticateHeaders(r *http.Request) error
}

// digest hashes a credential so comparisons take the same time whatever the
// credential's length.
func digest(s string) [sha256.Size]byte { return sha256.Sum256([]byte(s)) }

// BearerAuth accepts `Authorization: Bearer <token>` for any configured token.
type BearerAuth struct {
	tokens [][sha256.Size]byte
}

// NewBearer returns a BearerAuth for one or more tokens (several allow
// rotation). Empty tokens are refused.
func NewBearer(tokens []string) (*BearerAuth, error) {
	if len(tokens) == 0 {
		return nil, configErrorf("auth.tokens", "set at least one token", "bearer auth needs a token")
	}
	b := &BearerAuth{}
	for _, t := range tokens {
		if t == "" {
			return nil, configErrorf("auth.tokens", "remove the empty token", "bearer token is empty")
		}
		b.tokens = append(b.tokens, digest(t))
	}
	return b, nil
}

// AuthenticateHeaders implements HeaderAuthenticator.
func (b *BearerAuth) AuthenticateHeaders(r *http.Request) error {
	h := r.Header.Get("Authorization")
	if h == "" {
		return authFail(ReasonMissing)
	}
	const prefix = "bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return authFail(ReasonFormat)
	}
	got := digest(strings.TrimSpace(h[len(prefix):]))
	ok := 0
	for i := range b.tokens { // no early exit: every token is compared
		ok |= subtle.ConstantTimeCompare(got[:], b.tokens[i][:])
	}
	if ok != 1 {
		return authFail(ReasonMismatch)
	}
	return nil
}

// BasicAuth accepts one username and password.
type BasicAuth struct {
	user, pass [sha256.Size]byte
}

// NewBasic returns a BasicAuth. An empty username or password is refused.
func NewBasic(username, password string) (*BasicAuth, error) {
	if username == "" || password == "" {
		return nil, configErrorf("auth.username", "set both username and password", "basic auth needs a username and a password")
	}
	return &BasicAuth{user: digest(username), pass: digest(password)}, nil
}

// AuthenticateHeaders implements HeaderAuthenticator.
func (b *BasicAuth) AuthenticateHeaders(r *http.Request) error {
	if r.Header.Get("Authorization") == "" {
		return authFail(ReasonMissing)
	}
	u, p, ok := r.BasicAuth()
	if !ok {
		return authFail(ReasonFormat)
	}
	gu, gp := digest(u), digest(p)
	// Both comparisons always run.
	if subtle.ConstantTimeCompare(gu[:], b.user[:])&subtle.ConstantTimeCompare(gp[:], b.pass[:]) != 1 {
		return authFail(ReasonMismatch)
	}
	return nil
}

// MTLSAuth accepts a request whose TLS connection presented a client
// certificate that the server's ClientCAs verified. The handshake does the
// verification (see TLSConfig); this only checks that it happened.
type MTLSAuth struct{}

// AuthenticateHeaders implements HeaderAuthenticator.
func (MTLSAuth) AuthenticateHeaders(r *http.Request) error {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return authFail(ReasonMissing)
	}
	if len(r.TLS.VerifiedChains) == 0 {
		return authFail(ReasonMismatch)
	}
	return nil
}
