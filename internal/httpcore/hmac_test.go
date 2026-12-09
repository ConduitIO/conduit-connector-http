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
	"strconv"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore/httpcoretest"
	"github.com/matryer/is"
)

func mustHMAC(t *testing.T, cfg httpcore.HMACConfig) *httpcore.HMACVerifier {
	t.Helper()
	v, err := httpcore.NewHMAC(cfg)
	if err != nil {
		t.Fatalf("NewHMAC: %v", err)
	}
	return v
}

func wantReason(t *testing.T, err error, want httpcore.Reason) {
	t.Helper()
	got, ok := httpcore.ReasonOf(err)
	if !ok || got != want {
		t.Fatalf("got err %v (reason %q, ok=%v), want reason %q", err, got, ok, want)
	}
}

// TestHMAC_VendorVectors checks each scheme against an example a vendor
// publishes, or says where the example comes from when none exists. Recency
// is checked against the vector's own timestamp, so the tests do not depend
// on the clock.
func TestHMAC_VendorVectors(t *testing.T) {
	tests := []struct {
		name   string
		cfg    httpcore.HMACConfig
		header http.Header
		body   string
		// source says where the vector comes from.
		source string
	}{
		{
			name: "github: docs.github.com validating-webhook-deliveries",
			cfg:  httpcore.HMACConfig{Scheme: httpcore.SchemeGitHub, Secrets: []string{"It's a Secret to Everybody"}},
			header: http.Header{"X-Hub-Signature-256": {
				"sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17"}},
			body:   "Hello, World!",
			source: "GitHub docs, fetched 2026-12-08",
		},
		{
			name: "slack: docs.slack.dev verifying-requests-from-slack",
			cfg: httpcore.HMACConfig{Scheme: httpcore.SchemeSlack, Secrets: []string{"8f742231b10e8888abcd99yyyzzz85a5"},
				Tolerance: httpcore.DefaultTolerance},
			header: http.Header{
				"X-Slack-Request-Timestamp": {"1531420618"},
				"X-Slack-Signature":         {"v0=a2114d57b48eac39b9ad189dd8316235a7b4a8d21a10bd27519666489c69b503"},
			},
			body: "token=xyzz0WbapA4vBCDEFasx0q6G&team_id=T1DC2JH3J&team_domain=testteamnow&channel_id=G8PSS9T3V" +
				"&channel_name=foobar&user_id=U2CERLKJA&user_name=roadrunner&command=%2Fwebhook-collect&text=" +
				"&response_url=https%3A%2F%2Fhooks.slack.com%2Fcommands%2FT1DC2JH3J%2F397700885554%2F96rGlfmibIGlgcZRskXaIFfN" +
				"&trigger_id=398738663015.47445629121.803a0bc887a14d10d2c447fce8b6703c",
			source: "Slack docs, fetched 2026-12-08",
		},
		{
			name: "standard webhooks: Svix reference library vector",
			cfg: httpcore.HMACConfig{Scheme: httpcore.SchemeStandard, Secrets: []string{"whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"},
				Tolerance: httpcore.DefaultTolerance},
			header: http.Header{
				"Webhook-Id":        {"msg_p5jXN8AQM9LWM0D4loKWxJek"},
				"Webhook-Timestamp": {"1614265330"},
				"Webhook-Signature": {"v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="},
			},
			body:   `{"test": 2432232314}`,
			source: "Svix library test vector (the standard-webhooks spec publishes no secret with its example)",
		},
		{
			name: "stripe: computed independently with openssl",
			cfg: httpcore.HMACConfig{Scheme: httpcore.SchemeStripe, Secrets: []string{"whsec_test_secret_for_stripe"},
				Tolerance: httpcore.DefaultTolerance},
			header: http.Header{"Stripe-Signature": {
				// v0 and an unrelated v1 are ignored and tried respectively, as the Stripe docs example shows.
				"t=1700000000,v1=5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd," +
					"v1=00416734c8c69d6bc5fc17b69665f97c424fc889c14c844484ad49fde5709f94,v0=6ffbb59b2300aae63f272406069a9788598b792a944a07aba816edb039989a39"}},
			body:   `{"id":"evt_1","object":"event"}`,
			source: "openssl dgst -sha256 -hmac over '<t>.<body>'; docs.stripe.com publishes no secret with its header example",
		},
		{
			name: "generic-sha256 with timestamp: computed independently with openssl",
			cfg: httpcore.HMACConfig{Scheme: httpcore.SchemeGenericSHA256, Secrets: []string{"gen-secret"}, Header: "X-Sig",
				Prefix: "sha256=", TimestampHeader: "X-Ts", Tolerance: httpcore.DefaultTolerance},
			header: http.Header{"X-Sig": {"sha256=40b3eff0cc5d365a2f71e3929e01052912031db997e5e663d656f6a88bc4fe1f"}, "X-Ts": {"1700000000"}},
			body:   "hello",
			source: "openssl dgst -sha256 -hmac over '<timestamp>.<body>'",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v := mustHMAC(t, tc.cfg)
			// Pin "now" to the vector's own timestamp.
			var ts int64
			for _, k := range []string{"X-Slack-Request-Timestamp", "Webhook-Timestamp", "X-Ts"} {
				if s := tc.header.Get(k); s != "" {
					ts, _ = strconv.ParseInt(s, 10, 64)
				}
			}
			if ts == 0 {
				ts = 1700000000
			}
			now := time.Unix(ts, 0)
			if err := v.Verify(tc.header, []byte(tc.body), now); err != nil {
				t.Fatalf("vector from %s failed: %v", tc.source, err)
			}
			if tc.cfg.Scheme != httpcore.SchemeGitHub {
				wantReason(t, v.Verify(tc.header, []byte(tc.body), now.Add(httpcore.DefaultTolerance+time.Second)), httpcore.ReasonStale)
				wantReason(t, v.Verify(tc.header, []byte(tc.body), now.Add(-httpcore.DefaultTolerance-time.Second)), httpcore.ReasonStale)
			}
			wantReason(t, v.Verify(tc.header, append([]byte(tc.body), ' '), now), httpcore.ReasonMismatch)
		})
	}
}

func TestHMAC_Reasons(t *testing.T) {
	cfg := httpcore.HMACConfig{Scheme: httpcore.SchemeStripe, Secrets: []string{"k"}, Tolerance: time.Minute}
	v := mustHMAC(t, cfg)
	now := time.Unix(1700000000, 0)
	body := []byte("{}")

	h := http.Header{}
	wantReason(t, v.Verify(h, body, now), httpcore.ReasonMissing)

	for _, bad := range []string{"garbage", "t=abc,v1=00", "t=1700000000", "v1=00", "t=1700000000,v1=zz", "t=-5,v1=00"} {
		h = http.Header{"Stripe-Signature": {bad}}
		wantReason(t, v.Verify(h, body, now), httpcore.ReasonFormat)
	}

	h = http.Header{}
	httpcoretest.Sign(cfg, "other", h, body, now, "")
	wantReason(t, v.Verify(h, body, now), httpcore.ReasonMismatch)

	h = http.Header{}
	httpcoretest.Sign(cfg, "k", h, body, now.Add(-time.Hour), "")
	wantReason(t, v.Verify(h, body, now), httpcore.ReasonStale)
}

func TestHMAC_Rotation(t *testing.T) {
	is := is.New(t)
	now := time.Unix(1700000000, 0)
	body := []byte(`{"a":1}`)
	for _, scheme := range []httpcore.Scheme{httpcore.SchemeGitHub, httpcore.SchemeStripe, httpcore.SchemeSlack, httpcore.SchemeStandard} {
		cfg := httpcore.HMACConfig{Scheme: scheme, Secrets: []string{"old-secret", "new-secret"}, Tolerance: time.Minute}
		v := mustHMAC(t, cfg)
		for _, signWith := range []string{"old-secret", "new-secret"} {
			h := http.Header{}
			httpcoretest.Sign(cfg, signWith, h, body, now, "msg_1")
			is.NoErr(v.Verify(h, body, now))
		}
		h := http.Header{}
		httpcoretest.Sign(cfg, "removed-secret", h, body, now, "msg_1")
		wantReason(t, v.Verify(h, body, now), httpcore.ReasonMismatch)
	}
}

func TestHMAC_ConfigRefusals(t *testing.T) {
	tests := map[string]httpcore.HMACConfig{
		"unknown scheme":        {Scheme: "nope", Secrets: []string{"k"}},
		"no secret":             {Scheme: httpcore.SchemeGitHub},
		"empty secret":          {Scheme: httpcore.SchemeGitHub, Secrets: []string{""}},
		"stripe tolerance zero": {Scheme: httpcore.SchemeStripe, Secrets: []string{"k"}},
		"slack tolerance neg":   {Scheme: httpcore.SchemeSlack, Secrets: []string{"k"}, Tolerance: -time.Second},
		"standard bad whsec":    {Scheme: httpcore.SchemeStandard, Secrets: []string{"whsec_!!!"}, Tolerance: time.Minute},
		"generic no header":     {Scheme: httpcore.SchemeGenericSHA256, Secrets: []string{"k"}},
		"generic bad encoding":  {Scheme: httpcore.SchemeGenericSHA256, Secrets: []string{"k"}, Header: "X", Encoding: "rot13"},
		"generic ts no tol":     {Scheme: httpcore.SchemeGenericSHA256, Secrets: []string{"k"}, Header: "X", TimestampHeader: "T"},
	}
	for name, cfg := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := httpcore.NewHMAC(cfg)
			var ce *httpcore.Error
			if err == nil {
				t.Fatal("want a config error")
			}
			if !asErr(err, &ce) || ce.Code != httpcore.CodeConfigInvalid || ce.Path == "" || ce.Fix == "" {
				t.Fatalf("want a coded error with path and fix, got %#v", err)
			}
		})
	}
	// GitHub and generic without timestamp need no tolerance.
	for _, cfg := range []httpcore.HMACConfig{
		{Scheme: httpcore.SchemeGitHub, Secrets: []string{"k"}},
		{Scheme: httpcore.SchemeGenericSHA256, Secrets: []string{"k"}, Header: "X"},
	} {
		if _, err := httpcore.NewHMAC(cfg); err != nil {
			t.Fatalf("%+v: %v", cfg, err)
		}
	}
}

func TestHMAC_StandardMultipleSignaturesAndVersions(t *testing.T) {
	cfg := httpcore.HMACConfig{Scheme: httpcore.SchemeStandard, Secrets: []string{"plain-secret"}, Tolerance: time.Minute}
	v := mustHMAC(t, cfg)
	now := time.Unix(1700000000, 0)
	body := []byte("x")
	good := http.Header{}
	httpcoretest.Sign(cfg, "plain-secret", good, body, now, "msg_1")
	// The spec example: a v2a entry and a wrong v1 around the right one.
	good.Set("webhook-signature", "v2a,AAAA v1,AAAA "+good.Get("webhook-signature"))
	if err := v.Verify(good, body, now); err != nil {
		t.Fatal(err)
	}
	only2a := http.Header{"Webhook-Id": {"m"}, "Webhook-Timestamp": {"1700000000"}, "Webhook-Signature": {"v2a,AAAA"}}
	wantReason(t, v.Verify(only2a, body, now), httpcore.ReasonFormat)
}

func TestHMAC_ErrorNeverCarriesPresentedValue(t *testing.T) {
	v := mustHMAC(t, httpcore.HMACConfig{Scheme: httpcore.SchemeGitHub, Secrets: []string{"k"}})
	const secretish = //nolint:gosec // a fake signature, not a credential
	"sha256=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	err := v.Verify(http.Header{"X-Hub-Signature-256": {secretish}}, []byte("b"), time.Now())
	if err == nil || contains(err.Error(), "deadbeef") {
		t.Fatalf("error must exist and not echo the signature: %v", err)
	}
}

func FuzzParseStripeSignature(f *testing.F) {
	f.Add("t=1700000000,v1=00,v0=11")
	f.Add("t=,v1=")
	f.Add(",,,=,=")
	f.Fuzz(func(t *testing.T, s string) {
		rawT, ts, sigs, err := httpcore.ParseStripeSignature(s)
		if err != nil {
			if _, ok := httpcore.ReasonOf(err); !ok {
				t.Fatalf("non-AuthError %v", err)
			}
			return
		}
		if rawT == "" || len(sigs) == 0 || ts.IsZero() && rawT != "0" {
			t.Fatalf("success with empty parts: %q %v %v", rawT, ts, sigs)
		}
	})
}

func FuzzParseStandardSignatures(f *testing.F) {
	f.Add("v1,K5oZfzN95Z9UVu1EsfQmfVNQhnkZ2pj9o9NDN/H/pI4= v2a,kG9X")
	f.Add("v1, v1,")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := httpcore.ParseStandardSignatures(s)
		if (err == nil) != (len(c) > 0) {
			t.Fatalf("err=%v candidates=%d", err, len(c))
		}
	})
}

func FuzzVerify(f *testing.F) {
	f.Add(uint8(1), "t=1700000000,v1=00", "1700000000", "body")
	f.Add(uint8(3), "v1,AAAA", "x", "")
	schemes := []httpcore.Scheme{httpcore.SchemeGitHub, httpcore.SchemeStripe, httpcore.SchemeSlack, httpcore.SchemeStandard, httpcore.SchemeGenericSHA256}
	f.Fuzz(func(t *testing.T, which uint8, sig, ts, body string) {
		sch := schemes[int(which)%len(schemes)]
		v, err := httpcore.NewHMAC(httpcore.HMACConfig{Scheme: sch, Secrets: []string{"k"}, Header: "X-Sig", TimestampHeader: "X-Ts", Tolerance: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{}
		for _, k := range []string{"X-Hub-Signature-256", "Stripe-Signature", "X-Slack-Signature", "Webhook-Signature", "X-Sig"} {
			h.Set(k, sig)
		}
		for _, k := range []string{"X-Slack-Request-Timestamp", "Webhook-Timestamp", "X-Ts", "Webhook-Id"} {
			h.Set(k, ts)
		}
		// Random input must be refused (never accepted: the secret is unknown) and never panic.
		if err := v.Verify(h, []byte(body), time.Unix(1700000000, 0)); err == nil {
			t.Fatalf("scheme %s accepted a forged request", sch)
		}
	})
}
