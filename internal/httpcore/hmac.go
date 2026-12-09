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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Scheme names a fixed HMAC signature scheme. The set is closed: there is no
// template language for signed content.
type Scheme string

// The supported schemes.
const (
	// SchemeGitHub signs the raw body, header X-Hub-Signature-256 =
	// "sha256=" + hex. It has no timestamp, so it cannot detect a replay.
	SchemeGitHub Scheme = "github"
	// SchemeStripe signs "<t>.<body>"; header Stripe-Signature =
	// "t=<unix>,v1=<hex>[,v1=<hex>...]"; other versions are ignored.
	SchemeStripe Scheme = "stripe"
	// SchemeSlack signs "v0:<timestamp>:<body>"; header X-Slack-Signature =
	// "v0=" + hex with X-Slack-Request-Timestamp.
	SchemeSlack Scheme = "slack"
	// SchemeStandard is Standard Webhooks: signs "<id>.<timestamp>.<body>"
	// with headers webhook-id, webhook-timestamp and webhook-signature, a
	// space separated list of "v1,<base64>" entries; other versions are
	// ignored. A secret prefixed "whsec_" is base64 decoded to the key.
	SchemeStandard Scheme = "standard"
	// SchemeGenericSHA256 signs the raw body (or "<timestamp>.<body>" when a
	// TimestampHeader is configured) with a configurable header, optional
	// prefix and hex or base64 encoding.
	SchemeGenericSHA256 Scheme = "generic-sha256"
)

// DefaultTolerance is the recency window of the schemes that carry a
// timestamp (5 minutes, the value Stripe, Slack and Standard Webhooks use).
const DefaultTolerance = 5 * time.Minute

// maxSignatureCandidates bounds how many signatures in one header are tried.
const maxSignatureCandidates = 16

// HMACConfig configures an HMACVerifier.
type HMACConfig struct {
	Scheme Scheme
	// Secrets are all accepted, which allows rotation. At least one.
	Secrets []string
	// Tolerance is the accepted distance between the signed timestamp and now,
	// in either direction. It must be positive for every scheme that carries
	// a timestamp: zero is refused rather than defaulted, because a zero
	// tolerance is how recency checks get disabled (Stripe's docs call it out).
	Tolerance time.Duration

	// The remaining fields apply to SchemeGenericSHA256 only.

	// Header carries the signature.
	Header string
	// Prefix is stripped from the header value before decoding (e.g. "sha256=").
	Prefix string
	// Encoding is "hex" (default) or "base64".
	Encoding string
	// TimestampHeader, when set, makes the signed content "<timestamp>.<body>"
	// and enforces Tolerance.
	TimestampHeader string
}

// HMACVerifier verifies a request body against a Scheme.
type HMACVerifier struct {
	cfg  HMACConfig
	keys [][]byte
}

// NewHMAC validates cfg and returns a verifier.
func NewHMAC(cfg HMACConfig) (*HMACVerifier, error) {
	switch cfg.Scheme {
	case SchemeGitHub, SchemeStripe, SchemeSlack, SchemeStandard, SchemeGenericSHA256:
	default:
		return nil, configErrorf("auth.hmac.scheme", "use one of github, stripe, slack, standard, generic-sha256",
			"unknown HMAC scheme %q", string(cfg.Scheme))
	}
	if len(cfg.Secrets) == 0 {
		return nil, configErrorf("auth.hmac.secrets", "set at least one secret", "HMAC auth needs a secret")
	}
	v := &HMACVerifier{cfg: cfg}
	for _, s := range cfg.Secrets {
		if s == "" {
			return nil, configErrorf("auth.hmac.secrets", "remove the empty secret", "HMAC secret is empty")
		}
		k := []byte(s)
		if cfg.Scheme == SchemeStandard && strings.HasPrefix(s, "whsec_") {
			dec, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, "whsec_"))
			if err != nil || len(dec) == 0 {
				return nil, configErrorf("auth.hmac.secrets", "use the whsec_ secret exactly as issued",
					"a whsec_ secret is not valid base64")
			}
			k = dec
		}
		v.keys = append(v.keys, k)
	}
	if v.hasTimestamp() && cfg.Tolerance <= 0 {
		return nil, configErrorf("auth.hmac.tolerance", "use a positive duration such as 5m",
			"tolerance %s disables the recency check and is refused", cfg.Tolerance)
	}
	if cfg.Scheme == SchemeGenericSHA256 {
		if cfg.Header == "" {
			return nil, configErrorf("auth.hmac.header", "name the header that carries the signature",
				"generic-sha256 needs a header")
		}
		switch cfg.Encoding {
		case "", "hex", "base64":
		default:
			return nil, configErrorf("auth.hmac.encoding", "use hex or base64", "unknown encoding %q", cfg.Encoding)
		}
	}
	return v, nil
}

func (v *HMACVerifier) hasTimestamp() bool {
	switch v.cfg.Scheme {
	case SchemeStripe, SchemeSlack, SchemeStandard:
		return true
	case SchemeGenericSHA256:
		return v.cfg.TimestampHeader != ""
	default:
		return false
	}
}

// Verify checks body, the exact bytes read from the wire, against the
// signature in h. now is the verification time. It returns nil or an
// *AuthError. Verification precedes recency: Reason stale means the signature
// is authentic and old (or the clocks disagree), not merely that a header was
// out of range.
//
// Invariant 6: Verify never parses body; it hashes the bytes it is given.
func (v *HMACVerifier) Verify(h http.Header, body []byte, now time.Time) error {
	prefix, candidates, ts, hasTS, err := v.extract(h)
	if err != nil {
		return err
	}
	matched := false
	for _, key := range v.keys { // every key and candidate is compared
		mac := hmac.New(sha256.New, key)
		mac.Write(prefix)
		mac.Write(body)
		sum := mac.Sum(nil)
		for _, c := range candidates {
			if hmac.Equal(sum, c) {
				matched = true
			}
		}
	}
	if !matched {
		return authFail(ReasonMismatch)
	}
	if hasTS {
		d := now.Sub(ts)
		if d < 0 {
			d = -d
		}
		if d > v.cfg.Tolerance {
			return authFail(ReasonStale)
		}
	}
	return nil
}

// extract returns the bytes that precede the body in the signed content, the
// decoded candidate signatures and the signed timestamp, if the scheme has one.
func (v *HMACVerifier) extract(h http.Header) (prefix []byte, cands [][]byte, ts time.Time, hasTS bool, err error) {
	switch v.cfg.Scheme {
	case SchemeGitHub:
		cands, err = oneCandidate(h.Get("X-Hub-Signature-256"), "sha256=", "hex")
		return nil, cands, ts, false, err
	case SchemeStripe:
		return v.extractStripe(h.Get("Stripe-Signature"))
	case SchemeSlack:
		raw := h.Get("X-Slack-Request-Timestamp")
		tsv, ok, e := parseUnix(raw)
		if e != nil {
			return nil, nil, ts, false, e
		}
		if !ok {
			return nil, nil, ts, false, authFail(ReasonMissing)
		}
		cands, err = oneCandidate(h.Get("X-Slack-Signature"), "v0=", "hex")
		if err != nil {
			return nil, nil, ts, false, err
		}
		// The signed content uses the timestamp exactly as sent.
		return []byte("v0:" + raw + ":"), cands, tsv, true, nil
	case SchemeStandard:
		return v.extractStandard(h)
	default: // generic
		return v.extractGeneric(h)
	}
}

func (v *HMACVerifier) extractStripe(header string) (prefix []byte, cands [][]byte, ts time.Time, hasTS bool, err error) {
	if header == "" {
		return nil, nil, ts, false, authFail(ReasonMissing)
	}
	rawT, t, sigs, err := ParseStripeSignature(header)
	if err != nil {
		return nil, nil, ts, false, err
	}
	for _, s := range sigs {
		if b, e := hex.DecodeString(s); e == nil {
			cands = append(cands, b)
		}
	}
	if len(cands) == 0 {
		return nil, nil, ts, false, authFail(ReasonFormat)
	}
	return []byte(rawT + "."), cands, t, true, nil
}

// ParseStripeSignature parses a Stripe-Signature header into its timestamp (as
// sent and parsed) and its v1 signatures (hex strings, undecoded). Entries of other versions
// (v0, the test-mode scheme) are ignored. It returns an *AuthError.
func ParseStripeSignature(header string) (rawT string, t time.Time, sigs []string, err error) {
	var haveT bool
	for _, part := range strings.Split(header, ",") {
		k, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			ts, okTS, err := parseUnix(val)
			if err != nil || !okTS {
				return "", time.Time{}, nil, authFail(ReasonFormat)
			}
			rawT, t, haveT = val, ts, true
		case "v1":
			if len(sigs) < maxSignatureCandidates {
				sigs = append(sigs, val)
			}
		}
	}
	if !haveT || len(sigs) == 0 {
		return "", time.Time{}, nil, authFail(ReasonFormat)
	}
	return rawT, t, sigs, nil
}

func (v *HMACVerifier) extractStandard(h http.Header) (prefix []byte, cands [][]byte, ts time.Time, hasTS bool, err error) {
	id, rawTS, sig := h.Get("webhook-id"), h.Get("webhook-timestamp"), h.Get("webhook-signature")
	if id == "" || rawTS == "" || sig == "" {
		return nil, nil, ts, false, authFail(ReasonMissing)
	}
	t, ok, e := parseUnix(rawTS)
	if e != nil || !ok {
		return nil, nil, ts, false, authFail(ReasonFormat)
	}
	cands, err = ParseStandardSignatures(sig)
	if err != nil {
		return nil, nil, ts, false, err
	}
	// The signed content uses the timestamp exactly as sent.
	return []byte(id + "." + rawTS + "."), cands, t, true, nil
}

// ParseStandardSignatures decodes the v1 entries of a webhook-signature header
// (space separated "v1,<base64>"). Entries of other versions are ignored. It
// returns an *AuthError with ReasonFormat when no v1 entry decodes.
func ParseStandardSignatures(header string) ([][]byte, error) {
	var out [][]byte
	for _, e := range strings.Fields(header) {
		ver, val, ok := strings.Cut(e, ",")
		if !ok || ver != "v1" {
			continue
		}
		b, err := base64.StdEncoding.Strict().DecodeString(val)
		if err != nil || len(b) == 0 {
			continue
		}
		out = append(out, b)
		if len(out) == maxSignatureCandidates {
			break
		}
	}
	if len(out) == 0 {
		return nil, authFail(ReasonFormat)
	}
	return out, nil
}

func (v *HMACVerifier) extractGeneric(h http.Header) (prefix []byte, cands [][]byte, ts time.Time, hasTS bool, err error) {
	enc := v.cfg.Encoding
	if enc == "" {
		enc = "hex"
	}
	cands, err = oneCandidate(h.Get(v.cfg.Header), v.cfg.Prefix, enc)
	if err != nil {
		return nil, nil, ts, false, err
	}
	if v.cfg.TimestampHeader == "" {
		return nil, cands, ts, false, nil
	}
	raw := h.Get(v.cfg.TimestampHeader)
	t, ok, e := parseUnix(raw)
	if e != nil {
		return nil, nil, ts, false, e
	}
	if !ok {
		return nil, nil, ts, false, authFail(ReasonMissing)
	}
	return []byte(raw + "."), cands, t, true, nil
}

// oneCandidate decodes a single "<prefix><encoded>" header value.
func oneCandidate(value, prefix, encoding string) ([][]byte, error) {
	if value == "" {
		return nil, authFail(ReasonMissing)
	}
	if !strings.HasPrefix(value, prefix) {
		return nil, authFail(ReasonFormat)
	}
	enc := strings.TrimPrefix(value, prefix)
	var (
		b   []byte
		err error
	)
	if encoding == "base64" {
		b, err = base64.StdEncoding.Strict().DecodeString(enc)
	} else {
		b, err = hex.DecodeString(enc)
	}
	if err != nil || len(b) == 0 {
		return nil, authFail(ReasonFormat)
	}
	return [][]byte{b}, nil
}

// parseUnix parses a decimal Unix timestamp in seconds. An empty string is
// (zero, false, nil); a malformed one is a format error.
func parseUnix(s string) (time.Time, bool, error) {
	if s == "" {
		return time.Time{}, false, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || n > 1<<40 {
		return time.Time{}, false, authFail(ReasonFormat)
	}
	return time.Unix(n, 0), true, nil
}
