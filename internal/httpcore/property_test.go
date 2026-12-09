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

package httpcore_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore/httpcoretest"
	"pgregory.net/rapid"
)

var propertySchemes = []httpcore.Scheme{
	httpcore.SchemeGitHub, httpcore.SchemeStripe, httpcore.SchemeSlack, httpcore.SchemeStandard, httpcore.SchemeGenericSHA256,
}

func genConfig(t *rapid.T) httpcore.HMACConfig {
	cfg := httpcore.HMACConfig{
		Scheme:    rapid.SampledFrom(propertySchemes).Draw(t, "scheme"),
		Tolerance: time.Duration(rapid.IntRange(1, 600).Draw(t, "tolerance")) * time.Second,
	}
	if cfg.Scheme == httpcore.SchemeGenericSHA256 {
		cfg.Header = "X-Sig"
		cfg.Prefix = rapid.SampledFrom([]string{"", "sha256="}).Draw(t, "prefix")
		cfg.Encoding = rapid.SampledFrom([]string{"hex", "base64"}).Draw(t, "enc")
		if rapid.Bool().Draw(t, "withTS") {
			cfg.TimestampHeader = "X-Ts"
		}
	}
	return cfg
}

// TestHMACProperty_RoundTripAndMutations: a correctly signed request verifies
// at its own time; changing any single byte of the body, of the signature
// header, or of the signed timestamp makes it fail with an *AuthError.
func TestHMACProperty_RoundTripAndMutations(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cfg := genConfig(t)
		secret := rapid.StringMatching(`[A-Za-z0-9_-]{4,40}`).Draw(t, "secret")
		cfg.Secrets = []string{secret}
		body := rapid.SliceOfN(rapid.Byte(), 0, 512).Draw(t, "body")
		ts := time.Unix(rapid.Int64Range(1_000_000_000, 4_000_000_000).Draw(t, "ts"), 0)
		v, err := httpcore.NewHMAC(cfg)
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{}
		httpcoretest.Sign(cfg, secret, h, body, ts, "msg_"+secret)

		if err := v.Verify(h, body, ts); err != nil {
			t.Fatalf("signed request refused: %v", err)
		}

		// One byte of the body changes.
		if len(body) > 0 {
			i := rapid.IntRange(0, len(body)-1).Draw(t, "bodyIdx")
			mut := append([]byte(nil), body...)
			mut[i] ^= 1 << rapid.UintRange(0, 7).Draw(t, "bodyBit")
			mustReject(t, v.Verify(h, mut, ts), "body mutation")
		}

		// One byte of any signature or timestamp header changes.
		keys := make([]string, 0, len(h))
		for k := range h {
			keys = append(keys, k)
		}
		k := rapid.SampledFrom(sortedStrings(keys)).Draw(t, "header")
		val := h.Get(k)
		if val == "" {
			return
		}
		i := rapid.IntRange(0, len(val)-1).Draw(t, "hdrIdx")
		b := []byte(val)
		old := b[i]
		b[i] = rapid.ByteRange(0x20, 0x7e).Filter(func(c byte) bool { return !strings.EqualFold(string(c), string(old)) }).Draw(t, "hdrByte")
		mh := h.Clone()
		mh.Set(k, string(b))
		// Hex is case insensitive, so a case-only change is the same signature and is
		// excluded above; any other change must be refused. A different timestamp can still be a different valid message only if
		// its signature matched, which it cannot; so every mutation is refused.
		mustReject(t, v.Verify(mh, body, ts), "header "+k+" mutation")
	})
}

func mustReject(t *rapid.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s was accepted", what)
	}
	if _, ok := httpcore.ReasonOf(err); !ok {
		t.Fatalf("%s: error is not an AuthError: %v", what, err)
	}
}

func sortedStrings(s []string) []string {
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if strings.Compare(s[j], s[i]) < 0 {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s
}

// TestHMACProperty_RecencyIsSymmetric: for schemes with a timestamp, a valid
// signature is accepted exactly when |now-ts| <= tolerance.
func TestHMACProperty_RecencyIsSymmetric(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cfg := genConfig(t)
		if cfg.Scheme == httpcore.SchemeGitHub || (cfg.Scheme == httpcore.SchemeGenericSHA256 && cfg.TimestampHeader == "") {
			t.Skip()
		}
		cfg.Secrets = []string{"s3cret"}
		v, err := httpcore.NewHMAC(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ts := time.Unix(2_000_000_000, 0)
		h := http.Header{}
		httpcoretest.Sign(cfg, "s3cret", h, []byte("b"), ts, "msg_1")
		skew := time.Duration(rapid.IntRange(-1200, 1200).Draw(t, "skew")) * time.Second
		err = v.Verify(h, []byte("b"), ts.Add(skew))
		abs := skew
		if abs < 0 {
			abs = -abs
		}
		if want := abs <= cfg.Tolerance; (err == nil) != want {
			t.Fatalf("skew %s tolerance %s: accepted=%v want %v (%v)", skew, cfg.Tolerance, err == nil, want, err)
		}
		if err != nil {
			if r, _ := httpcore.ReasonOf(err); r != httpcore.ReasonStale {
				t.Fatalf("authentic old request must be stale, got %q", r)
			}
		}
	})
}
