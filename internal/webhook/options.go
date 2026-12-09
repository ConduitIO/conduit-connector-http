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

package webhook

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

// Stable error codes of the webhook source. Codes are API: never renamed.
const (
	// CodeSenderRequired: webhook mode needs sender.profile.
	CodeSenderRequired = "http.source.sender_required"
	// CodeSenderCannotReplay: the sender never retries a failed delivery.
	CodeSenderCannotReplay = "http.source.sender_cannot_replay"
	// CodeSenderRetryWindowShort: the sender's retry window is shorter than a
	// routine destination restart.
	CodeSenderRetryWindowShort = "http.source.sender_retry_window_short"
	// CodeAckTimeoutExceedsDeadline: ackTimeout is at or above the sender's
	// response deadline, so the sender would give up before the answer.
	CodeAckTimeoutExceedsDeadline = "http.source.ack_timeout_exceeds_deadline"
	// CodeAuthRequired: webhook mode needs an auth block.
	CodeAuthRequired = "http.source.auth_required"
	// CodeUnauthenticatedNotLoopback: auth.mode none is only allowed on a
	// loopback listener.
	CodeUnauthenticatedNotLoopback = "http.source.unauthenticated_not_loopback"
	// CodeIdempotencyConflict: the same idempotency key arrived with a
	// different body.
	CodeIdempotencyConflict = "http.source.idempotency_conflict"
	// CodeIdempotencyKeyInvalid: the idempotency key is malformed.
	CodeIdempotencyKeyInvalid = "http.source.idempotency_key_invalid"
	// CodeUnknownPosition: Ack for a position the source never issued.
	CodeUnknownPosition = "http.source.unknown_position"
)

// Batch modes and the explicit "no auth" mode.
const (
	batchNone      = "none"
	batchNDJSON    = "ndjson"
	batchJSONArray = "json-array"
	authNone       = "none"
)

// MinRetryWindowFloor is the shortest sender retry window the source accepts
// whatever minSenderRetryWindow says. The design refuses Slack because its
// roughly 6 minute window is shorter than a routine destination restart;
// 15 minutes is more than twice that. Below it a 503 during an ordinary
// deploy or restart loses events at the sender, which the connector cannot
// prevent or detect. minSenderRetryWindow may raise the bar, never lower it.
const MinRetryWindowFloor = 15 * time.Minute

// Options configures a Source. The connector's SDK-facing config (the root
// package's WebhookConfig) maps onto it field for field; it has no tags so
// the validation here is the one place the rules live.
type Options struct {
	ListenAddr   string
	ListenPath   string
	ListenMethod string

	TLSCertFile     string
	TLSKeyFile      string
	TLSClientCAFile string

	AuthMode                string
	AllowUnauthenticated    bool
	AuthBearerTokens        []string
	AuthBasicUsername       string
	AuthBasicPassword       string
	AuthHMACScheme          string
	AuthHMACSecrets         []string
	AuthHMACTolerance       time.Duration
	AuthHMACHeader          string
	AuthHMACPrefix          string
	AuthHMACEncoding        string
	AuthHMACTimestampHeader string

	SenderProfile        string
	SenderDeadline       time.Duration
	SenderRetryWindow    time.Duration
	MinSenderRetryWindow time.Duration

	AckTimeout                time.Duration
	SuccessStatus             int
	MaxBodyBytes              int64
	MaxPending                int
	MaxPendingBytes           int64
	MaxRequestsPerSecondPerIP float64
	BatchMode                 string
	ShutdownGrace             time.Duration
	DedupWindow               time.Duration
	DedupMaxKeys              int
	IdempotencyHeader         string
	MetadataHeaders           []string
}

// senderProfile is a verified description of a sender's replay behavior.
type senderProfile struct {
	name        string
	deadline    time.Duration
	defaultAck  time.Duration
	maxAck      time.Duration
	retryWindow time.Duration
}

func webhookErr(code, path, fix, format string, args ...any) *httpcore.Error {
	return &httpcore.Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}

// resolveProfile validates sender.profile against what the sender is known to
// do on a failed delivery and returns the limits that follow from it.
//
// Invariant 1 and 3: the response is the ack, so a sender that cannot replay
// turns every 503 into a lost event. Refuse it here rather than at runtime.
func (c *Options) resolveProfile() (senderProfile, error) {
	// guard: webhook-sender-required tests=^TestSource_RefusesMissingSenderProfile$ pkgs=./
	if c.SenderProfile == "" {
		return senderProfile{}, webhookErr(CodeSenderRequired, "sender.profile",
			"set sender.profile to stripe, standard or custom (see the connector README for each sender's retry behavior)",
			"webhook mode needs a declared sender profile")
	}
	var p senderProfile
	switch c.SenderProfile {
	case "stripe":
		// UNVERIFIED: Stripe's response deadline is not stated on the page the
		// design verified, so 10 s is assumed and the default is conservative.
		p = senderProfile{name: "stripe", deadline: 10 * time.Second, defaultAck: 5 * time.Second, maxAck: 9 * time.Second, retryWindow: 72 * time.Hour}
	case "standard":
		p = senderProfile{name: "standard", deadline: 15 * time.Second, defaultAck: 8 * time.Second, maxAck: 14 * time.Second, retryWindow: 72 * time.Hour}
	case "custom":
		if c.SenderDeadline <= 0 {
			return senderProfile{}, webhookErr(httpcore.CodeConfigInvalid, "sender.deadline",
				"set sender.deadline to the response time the sender allows (from the sender's documentation)",
				"a custom sender needs a deadline")
		}
		// guard: webhook-min-retry-window-floor tests=^TestSource_RefusesLoweredRetryWindowFloor$ pkgs=./
		if c.MinSenderRetryWindow < MinRetryWindowFloor {
			return senderProfile{}, webhookErr(httpcore.CodeConfigInvalid, "minSenderRetryWindow",
				fmt.Sprintf("use %s or more (the default is 1h); the floor cannot be lowered", MinRetryWindowFloor),
				"minSenderRetryWindow %s is below the hard floor %s", c.MinSenderRetryWindow, MinRetryWindowFloor)
		}
		// guard: webhook-sender-retry-window tests=^TestSource_RefusesShortRetryWindow$ pkgs=./
		if c.SenderRetryWindow < c.MinSenderRetryWindow {
			code := CodeSenderRetryWindowShort
			if c.SenderRetryWindow <= 0 {
				code = CodeSenderCannotReplay
			}
			return senderProfile{}, webhookErr(code, "sender.retryWindow",
				"put a queue that retries in front of the connector, or use a sender that retries for at least minSenderRetryWindow",
				"the sender retries for %s, below the minimum %s", c.SenderRetryWindow, c.MinSenderRetryWindow)
		}
		half := c.SenderDeadline / 2
		p = senderProfile{name: "custom", deadline: c.SenderDeadline, defaultAck: half,
			maxAck: c.SenderDeadline - time.Second, retryWindow: c.SenderRetryWindow}
	default:
		// guard: webhook-sender-profile tests=^TestSource_RefusesSendersThatCannotReplay$ pkgs=./
		if c.SenderProfile == "github" {
			return senderProfile{}, webhookErr(CodeSenderCannotReplay, "sender.profile",
				"GitHub does not redeliver failed deliveries: put a queue that retries in front of this connector",
				"the github sender never retries a delivery that got no 2xx, so a 503 would lose the event")
		}
		// guard: webhook-sender-profile-slack tests=^TestSource_RefusesSendersThatCannotReplay$ pkgs=./
		if c.SenderProfile == "slack" {
			return senderProfile{}, webhookErr(CodeSenderRetryWindowShort, "sender.profile",
				"Slack stops retrying after about 6 minutes: put a queue that retries in front of this connector",
				"the slack sender retries for about 6 minutes, shorter than a routine destination restart")
		}
		return senderProfile{}, webhookErr(httpcore.CodeConfigInvalid, "sender.profile",
			"use stripe, standard or custom", "unknown sender profile %q", c.SenderProfile)
	}
	if c.AckTimeout < 0 {
		return senderProfile{}, webhookErr(httpcore.CodeConfigInvalid, "ackTimeout", "use a positive duration or leave it unset",
			"ackTimeout %s is negative", c.AckTimeout)
	}
	// guard: webhook-ack-timeout-deadline tests=^TestSource_RefusesAckTimeoutAtDeadline$ pkgs=./
	if c.AckTimeout >= p.deadline {
		return senderProfile{}, webhookErr(CodeAckTimeoutExceedsDeadline, "ackTimeout",
			fmt.Sprintf("use an ackTimeout below %s", p.deadline),
			"ackTimeout %s is at or above the %s sender's response deadline %s", c.AckTimeout, p.name, p.deadline)
	}
	return p, nil
}

// ackTimeout is the configured value or the profile's default.
func (c *Options) ackTimeout(p senderProfile) time.Duration {
	if c.AckTimeout > 0 {
		return c.AckTimeout
	}
	return p.defaultAck
}

// buildAuth returns the header authenticator and the HMAC verifier for the
// configured auth mode (either may be nil).
func (c *Options) buildAuth() (httpcore.HeaderAuthenticator, *httpcore.HMACVerifier, error) {
	// guard: webhook-auth-required tests=^TestSource_RefusesNoAuth$ pkgs=./
	if c.AuthMode == "" {
		return nil, nil, webhookErr(CodeAuthRequired, "auth.mode",
			"set auth.mode to bearer, basic, hmac or mtls", "webhook mode needs authentication")
	}
	switch c.AuthMode {
	case authNone:
		if !c.AllowUnauthenticated {
			return nil, nil, webhookErr(CodeAuthRequired, "auth.mode",
				"set auth.mode to bearer, basic, hmac or mtls; none also needs allowUnauthenticated: true",
				"auth.mode none is an explicit opt-in")
		}
		// guard: webhook-unauthenticated-loopback tests=^TestSource_RefusesUnauthenticatedOffLoopback$ pkgs=./
		if !httpcore.IsLoopbackAddr(c.ListenAddr) {
			return nil, nil, webhookErr(CodeUnauthenticatedNotLoopback, "listen.addr",
				"listen on 127.0.0.1 or authenticate requests",
				"unauthenticated requests are only allowed on a loopback listener, not %q", c.ListenAddr)
		}
		return nil, nil, nil
	case "bearer":
		a, err := httpcore.NewBearer(trimAll(c.AuthBearerTokens))
		return a, nil, err
	case "basic":
		a, err := httpcore.NewBasic(c.AuthBasicUsername, c.AuthBasicPassword)
		return a, nil, err
	case "mtls":
		if c.TLSCertFile == "" || c.TLSClientCAFile == "" {
			return nil, nil, webhookErr(httpcore.CodeConfigInvalid, "tls.clientCAFile",
				"set tls.certFile, tls.keyFile and tls.clientCAFile", "mtls needs TLS and a client CA")
		}
		return httpcore.MTLSAuth{}, nil, nil
	case "hmac":
		v, err := httpcore.NewHMAC(httpcore.HMACConfig{
			Scheme: httpcore.Scheme(c.AuthHMACScheme), Secrets: trimAll(c.AuthHMACSecrets), Tolerance: c.AuthHMACTolerance,
			Header: c.AuthHMACHeader, Prefix: c.AuthHMACPrefix, Encoding: c.AuthHMACEncoding, TimestampHeader: c.AuthHMACTimestampHeader,
		})
		return nil, v, err
	default:
		return nil, nil, webhookErr(httpcore.CodeConfigInvalid, "auth.mode", "use bearer, basic, hmac, mtls or none",
			"unknown auth.mode %q", c.AuthMode)
	}
}

// trimAll trims spaces around list entries: "a, b" is a common way to write a
// list, and a secret with a stray leading space would never match, which
// shows up only as a genuine sender being refused.
func trimAll(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		out = append(out, strings.TrimSpace(s))
	}
	return out
}

// Validate checks everything that can be checked without binding a
// port. It runs when the pipeline is configured (so a bad config fails at
// creation) and again from New (so a source can never open unchecked).
func (c *Options) Validate() error {
	var errs []error
	if _, err := c.resolveProfile(); err != nil {
		errs = append(errs, err)
	}
	if _, _, err := c.buildAuth(); err != nil {
		errs = append(errs, err)
	}
	if c.SuccessStatus < 200 || c.SuccessStatus > 299 || c.SuccessStatus == 202 {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "successStatus",
			"use a 2xx status other than 202 (the source never answers accepted)", "successStatus %d is not allowed", c.SuccessStatus))
	}
	if c.MaxBodyBytes <= 0 || c.MaxPending <= 0 || c.MaxPendingBytes <= 0 || c.DedupMaxKeys <= 0 {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "maxBodyBytes",
			"set maxBodyBytes, maxPending, maxPendingBytes and dedupMaxKeys above zero", "a limit is not positive"))
	}
	if c.MaxPendingBytes < c.MaxBodyBytes {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "maxPendingBytes",
			"raise maxPendingBytes to at least maxBodyBytes", "no request of maxBodyBytes could ever be admitted"))
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "tls.certFile", "set tls.certFile and tls.keyFile together",
			"TLS needs both a certificate and a key"))
	}
	if !strings.HasPrefix(c.ListenPath, "/") {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "listen.path", "start the path with /", "listen.path %q", c.ListenPath))
	}
	if c.DedupWindow < 0 || c.ShutdownGrace < 0 {
		errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "dedupWindow", "use non-negative durations", "a duration is negative"))
	}
	if c.IdempotencyHeader != "" {
		if err := httpcore.ValidateHeader(c.IdempotencyHeader, ""); err != nil {
			errs = append(errs, webhookErr(httpcore.CodeConfigInvalid, "idempotencyHeader", "use a valid header name", "%v", err))
		}
	}
	return errors.Join(errs...)
}
