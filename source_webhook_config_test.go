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

package http

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

// openRefused configures and opens a webhook source and returns the coded
// error that stopped it, from Configure (Validate) or from Open.
func openRefused(t *testing.T, over map[string]string) (code string, phase string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inner, src, err := parseWebhook(ctx, newWebhookConfig(over))
	phase = "configure"
	if err == nil {
		phase = "open"
		err = src.Open(ctx, nil)
		if err == nil {
			_ = src.Teardown(context.Background())
			t.Fatalf("source opened with %v, want a refusal", over)
		}
	}
	_ = inner
	var ce *httpcore.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%v: not a coded error: %v", over, err)
	}
	if ce.Fix == "" || ce.Path == "" {
		t.Fatalf("%s lacks a path or fix: %+v", ce.Code, ce)
	}
	return ce.Code, phase
}

// TestSource_RefusesSendersThatCannotReplay: github and slack never open, a
// custom profile with no or a short retry window never opens, and a missing
// profile never opens. Every refusal is a coded error with a path and a fix.
func TestSource_RefusesSendersThatCannotReplay(t *testing.T) {
	tests := []struct {
		name string
		over map[string]string
		want string
	}{
		{"github", map[string]string{"sender.profile": "github"}, CodeSenderCannotReplay},
		{"slack", map[string]string{"sender.profile": "slack"}, CodeSenderRetryWindowShort},
		{"custom retryless", map[string]string{"sender.retryWindow": "0s"}, CodeSenderCannotReplay},
		{"custom negative window", map[string]string{"sender.retryWindow": "-1h"}, CodeSenderCannotReplay},
		{"custom short window", map[string]string{"sender.retryWindow": "30m"}, CodeSenderRetryWindowShort},
		{"custom window below a raised minimum", map[string]string{"sender.retryWindow": "2h", "minSenderRetryWindow": "6h"}, CodeSenderRetryWindowShort},
		{"unknown", map[string]string{"sender.profile": "bento"}, httpcore.CodeConfigInvalid},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, _ := openRefused(t, tc.over)
			// Validate and Open check the same thing; the message may carry
			// several joined errors, so look at the first.
			if code != tc.want {
				t.Fatalf("code %s, want %s", code, tc.want)
			}
		})
	}
}

func TestSource_RefusesMissingSenderProfile(t *testing.T) {
	code, _ := openRefused(t, map[string]string{"sender.profile": ""})
	if code != CodeSenderRequired {
		t.Fatalf("code %s", code)
	}
}

func TestSource_RefusesShortRetryWindow(t *testing.T) {
	if code, _ := openRefused(t, map[string]string{"sender.retryWindow": "59m"}); code != CodeSenderRetryWindowShort {
		t.Fatalf("code %s", code)
	}
}

// A custom sender that never retries (or whose window is negative, or whose
// floor was lowered to nothing) would lose every event on a 503. None of them
// may open, whatever minSenderRetryWindow says.
func TestSource_RefusesLoweredRetryWindowFloor(t *testing.T) {
	for _, over := range []map[string]string{
		{"sender.retryWindow": "0s", "minSenderRetryWindow": "0s"},
		{"sender.retryWindow": "0s", "minSenderRetryWindow": "-1h"},
		{"sender.retryWindow": "-5m", "minSenderRetryWindow": "-1h"},
		{"sender.retryWindow": "1m", "minSenderRetryWindow": "1s"},
		{"sender.retryWindow": "14m", "minSenderRetryWindow": "14m"},
		{"sender.retryWindow": "1h", "minSenderRetryWindow": "0s"},
	} {
		code, phase := openRefused(t, over)
		if phase != "configure" {
			t.Fatalf("%v: refused only at %s; Validate must refuse it", over, phase)
		}
		if code != httpcore.CodeConfigInvalid && code != CodeSenderCannotReplay && code != CodeSenderRetryWindowShort {
			t.Fatalf("%v: code %s", over, code)
		}
	}
	// The floor itself is allowed.
	h := newHarness(t, map[string]string{"sender.retryWindow": "15m", "minSenderRetryWindow": "15m"})
	_ = h
}

func TestSource_RefusesAckTimeoutAtDeadline(t *testing.T) {
	for _, over := range []map[string]string{
		{"ackTimeout": "10s"},                               // custom deadline 10s: at
		{"ackTimeout": "11s"},                               // above
		{"sender.profile": "stripe", "ackTimeout": "10s"},   // stripe deadline 10s
		{"sender.profile": "standard", "ackTimeout": "15s"}, // standard deadline 15s
		{"sender.profile": "standard", "ackTimeout": "1h"},
	} {
		if code, _ := openRefused(t, over); code != CodeAckTimeoutExceedsDeadline {
			t.Fatalf("%v: code %s", over, code)
		}
	}
}

func TestSource_AdmitsDeclaredProfilesAndDefaultsAckTimeout(t *testing.T) {
	for _, tc := range []struct {
		over map[string]string
		want time.Duration
	}{
		{map[string]string{"sender.profile": "stripe", "ackTimeout": ""}, 5 * time.Second},
		{map[string]string{"sender.profile": "standard", "ackTimeout": ""}, 8 * time.Second},
		{map[string]string{"sender.deadline": "20s", "ackTimeout": ""}, 10 * time.Second},
		{map[string]string{"ackTimeout": "9s"}, 9 * time.Second},
	} {
		h := newHarness(t, tc.over)
		if got := h.inner.webhook.AckTimeout(); got != tc.want {
			t.Fatalf("%v: ackTimeout %s, want %s", tc.over, got, tc.want)
		}
	}
}

func TestSource_RefusesNoAuth(t *testing.T) {
	for _, over := range []map[string]string{
		{"auth.mode": ""},
		{"auth.mode": "none"}, // without allowUnauthenticated
	} {
		if code, _ := openRefused(t, over); code != CodeAuthRequired {
			t.Fatalf("%v: code %s", over, code)
		}
	}
}

func TestSource_RefusesUnauthenticatedOffLoopback(t *testing.T) {
	for _, addr := range []string{":8080", "0.0.0.0:8080", "10.1.2.3:80"} {
		over := map[string]string{"auth.mode": "none", "allowUnauthenticated": "true", "listen.addr": addr}
		if code, _ := openRefused(t, over); code != CodeUnauthenticatedNotLoopback {
			t.Fatalf("%s: code %s", addr, code)
		}
	}
}

func TestSource_RefusesBadAuthAndLimits(t *testing.T) {
	for name, over := range map[string]map[string]string{
		"no token":           {"auth.bearer.tokens": ""},
		"hmac without key":   {"auth.mode": "hmac", "auth.hmac.scheme": "github"},
		"hmac zero tol":      {"auth.mode": "hmac", "auth.hmac.scheme": "stripe", "auth.hmac.secrets": "k", "auth.hmac.tolerance": "0s"},
		"mtls without CA":    {"auth.mode": "mtls"},
		"success 202":        {"successStatus": "202"},
		"success 301":        {"successStatus": "301"},
		"pending bytes tiny": {"maxBodyBytes": "1000", "maxPendingBytes": "10"},
		"cert without key":   {"tls.certFile": "/x"},
	} {
		t.Run(name, func(t *testing.T) {
			code, _ := openRefused(t, over)
			if code == "" {
				t.Fatal("no code")
			}
		})
	}
}

func TestSource_PollModeIsUnchangedAndStillNeedsURL(t *testing.T) {
	ctx := context.Background()
	if _, _, err := parseWebhook(ctx, map[string]string{"validateConnection": "false"}); err == nil || !strings.Contains(err.Error(), "url") {
		t.Fatalf("poll without url must still be refused, got %v", err)
	}
	if _, _, err := parseWebhook(ctx, map[string]string{"url": "http://localhost:1/x", "validateConnection": "false"}); err != nil {
		t.Fatalf("a config with none of the new parameters must stay valid: %v", err)
	}
	// The webhook parameters are ignored in poll mode, even invalid ones.
	if _, _, err := parseWebhook(ctx, map[string]string{"url": "http://localhost:1/x", "validateConnection": "false", "sender.profile": "github"}); err != nil {
		t.Fatalf("webhook parameters must not affect poll mode: %v", err)
	}
	// And in webhook mode no url is needed.
	if _, _, err := parseWebhook(ctx, newWebhookConfig(nil)); err != nil {
		t.Fatalf("webhook mode must not need url: %v", err)
	}
}
