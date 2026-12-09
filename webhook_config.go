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
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/webhook"
)

// Batch modes, shared by the source and the destination.
const (
	batchNone      = "none"
	batchNDJSON    = "ndjson"
	batchJSONArray = "json-array"
)

// Source modes.
const (
	modePoll    = "poll"
	modeWebhook = "webhook"
)

// Stable error codes of the webhook source, re-exported from the package that
// raises them.
const (
	CodeSenderRequired             = webhook.CodeSenderRequired
	CodeSenderCannotReplay         = webhook.CodeSenderCannotReplay
	CodeSenderRetryWindowShort     = webhook.CodeSenderRetryWindowShort
	CodeAckTimeoutExceedsDeadline  = webhook.CodeAckTimeoutExceedsDeadline
	CodeAuthRequired               = webhook.CodeAuthRequired
	CodeUnauthenticatedNotLoopback = webhook.CodeUnauthenticatedNotLoopback
	CodeIdempotencyConflict        = webhook.CodeIdempotencyConflict
	CodeIdempotencyKeyInvalid      = webhook.CodeIdempotencyKeyInvalid
	CodeUnknownPosition            = webhook.CodeUnknownPosition
)

// WebhookConfig holds the parameters of `mode: webhook`. They are ignored in
// `mode: poll`.
type WebhookConfig struct {
	// Mode selects what the source does. `poll` (default) is the original
	// polling source, frozen: it takes the parameters url, method,
	// pollingPeriod and the script.* parameters. `webhook` runs an HTTP
	// listener and answers each request with a 2xx only after the record it
	// carries has been durably handled downstream (acknowledged by the
	// destination). In `webhook` mode the url, method, pollingPeriod and
	// script.* parameters are not used.
	Mode string `json:"mode" default:"poll" validate:"inclusion=poll|webhook"`

	// ListenAddr is the address the webhook listener binds to.
	ListenAddr string `json:"listen.addr" default:":8080"`
	// ListenPath is the one path the listener serves; any other path is 404.
	ListenPath string `json:"listen.path" default:"/"`
	// ListenMethod is the request method accepted; any other method is 405.
	ListenMethod string `json:"listen.method" default:"POST" validate:"inclusion=POST|PUT|PATCH"`

	// TLSCertFile and TLSKeyFile enable TLS on the listener.
	TLSCertFile string `json:"tls.certFile"`
	// TLSKeyFile is the private key for tls.certFile.
	TLSKeyFile string `json:"tls.keyFile"`
	// TLSClientCAFile is the CA that client certificates must chain to; needed
	// for `auth.mode: mtls`.
	TLSClientCAFile string `json:"tls.clientCAFile"`

	// AuthMode authenticates every request: `bearer`, `basic`, `hmac` or
	// `mtls`. A webhook source with no auth mode refuses to open. `none` is
	// refused unless allowUnauthenticated is true and the listener is on
	// loopback.
	AuthMode string `json:"auth.mode"`
	// AllowUnauthenticated is the explicit opt-in for `auth.mode: none`.
	AllowUnauthenticated bool `json:"allowUnauthenticated"`
	// AuthBearerTokens are the accepted bearer tokens (several allow rotation;
	// spaces around each are trimmed).
	AuthBearerTokens []string `json:"auth.bearer.tokens"`
	// AuthBasicUsername is the accepted basic auth username.
	AuthBasicUsername string `json:"auth.basic.username"`
	// AuthBasicPassword is the accepted basic auth password.
	AuthBasicPassword string `json:"auth.basic.password"`
	// AuthHMACScheme is the signature scheme: `github`, `stripe`, `slack`,
	// `standard` (Standard Webhooks) or `generic-sha256`.
	AuthHMACScheme string `json:"auth.hmac.scheme"`
	// AuthHMACSecrets are the accepted signing secrets (several allow
	// rotation; spaces around each are trimmed).
	AuthHMACSecrets []string `json:"auth.hmac.secrets"`
	// AuthHMACTolerance is how far a signed timestamp may be from now, in
	// either direction, for schemes that carry one. Zero or negative is refused.
	AuthHMACTolerance time.Duration `json:"auth.hmac.tolerance" default:"5m"`
	// AuthHMACHeader is the signature header of `generic-sha256`.
	AuthHMACHeader string `json:"auth.hmac.header"`
	// AuthHMACPrefix is stripped from the `generic-sha256` header value.
	AuthHMACPrefix string `json:"auth.hmac.prefix"`
	// AuthHMACEncoding is the `generic-sha256` signature encoding: `hex` or `base64`.
	AuthHMACEncoding string `json:"auth.hmac.encoding" default:"hex"`
	// AuthHMACTimestampHeader makes `generic-sha256` sign `<timestamp>.<body>`
	// and enforce the tolerance.
	AuthHMACTimestampHeader string `json:"auth.hmac.timestampHeader"`

	// SenderProfile declares which kind of sender calls this endpoint. The
	// response is the acknowledgement, so the sender must retry a request that
	// got no 2xx. Profiles: `stripe`, `standard` (Standard Webhooks) and
	// `custom` are admitted. `github` (never retries) and `slack` (retries for
	// about 6 minutes) are refused when the source opens. Required.
	SenderProfile string `json:"sender.profile"`
	// SenderDeadline is how long the `custom` sender waits for a response.
	SenderDeadline time.Duration `json:"sender.deadline"`
	// SenderRetryWindow is how long the `custom` sender keeps retrying a
	// request that got no 2xx. It must be positive and at least
	// minSenderRetryWindow (which is at least 15 minutes).
	SenderRetryWindow time.Duration `json:"sender.retryWindow"`
	// MinSenderRetryWindow is the shortest retry window the source accepts for
	// a `custom` sender. It cannot be set below 15 minutes: below that a 503
	// during a routine restart loses events at the sender.
	MinSenderRetryWindow time.Duration `json:"minSenderRetryWindow" default:"1h"`

	// AckTimeout is how long a request waits for its record to be
	// acknowledged before the source answers 503 (the record stays in flight
	// and may still be acknowledged; the sender's retry is then a duplicate
	// that the idempotency key can detect). Zero takes the sender profile's
	// default. It must be below the sender's response deadline.
	AckTimeout time.Duration `json:"ackTimeout"`
	// SuccessStatus is the 2xx status written after the acknowledgement.
	// 202 is refused: the source never answers "accepted".
	SuccessStatus int `json:"successStatus" default:"200"`
	// MaxBodyBytes is the largest accepted request body.
	MaxBodyBytes int64 `json:"maxBodyBytes" default:"1048576"`
	// MaxPending is the most records that may be in flight (received, not yet
	// acknowledged). At the limit new requests get 429 with Retry-After.
	MaxPending int `json:"maxPending" default:"1024"`
	// MaxPendingBytes is the most request body bytes that may be in flight.
	MaxPendingBytes int64 `json:"maxPendingBytes" default:"67108864"`
	// MaxRequestsPerSecondPerIP limits each peer address; 0 disables it.
	MaxRequestsPerSecondPerIP float64 `json:"maxRequestsPerSecondPerIP"`
	// BatchMode lets one request carry many records: `ndjson` or `json-array`.
	// The request is answered 2xx only when all of its records are
	// acknowledged. `none` (default) makes the body one record.
	BatchMode string `json:"batchMode" default:"none" validate:"inclusion=none|ndjson|json-array"`
	// ShutdownGrace is how long requests in flight may keep waiting for their
	// acknowledgement after the pipeline is asked to stop.
	ShutdownGrace time.Duration `json:"shutdownGrace" default:"10s"`
	// DedupWindow is how long the source remembers an acknowledged
	// idempotency key (in memory only; lost on restart). Zero turns the
	// replay cache off; in-flight coalescing and the 409 on a key reused with
	// another body while the first request is in flight still apply.
	DedupWindow time.Duration `json:"dedupWindow" default:"10m"`
	// DedupMaxKeys bounds that memory.
	DedupMaxKeys int `json:"dedupMaxKeys" default:"100000"`
	// IdempotencyHeader names the request header that carries the sender's
	// idempotency key. The Standard Webhooks `webhook-id` header is also used
	// when this one is absent.
	IdempotencyHeader string `json:"idempotencyHeader" default:"Idempotency-Key"`
	// MetadataHeaders lists request headers copied into record metadata as
	// `http.header.<lowercase name>` (for example an event type header).
	MetadataHeaders []string `json:"metadataHeaders"`
}

// options maps the SDK-facing parameters onto the webhook package.
func (c *WebhookConfig) options() webhook.Options {
	return webhook.Options{
		ListenAddr:                c.ListenAddr,
		ListenPath:                c.ListenPath,
		ListenMethod:              c.ListenMethod,
		TLSCertFile:               c.TLSCertFile,
		TLSKeyFile:                c.TLSKeyFile,
		TLSClientCAFile:           c.TLSClientCAFile,
		AuthMode:                  c.AuthMode,
		AllowUnauthenticated:      c.AllowUnauthenticated,
		AuthBearerTokens:          c.AuthBearerTokens,
		AuthBasicUsername:         c.AuthBasicUsername,
		AuthBasicPassword:         c.AuthBasicPassword,
		AuthHMACScheme:            c.AuthHMACScheme,
		AuthHMACSecrets:           c.AuthHMACSecrets,
		AuthHMACTolerance:         c.AuthHMACTolerance,
		AuthHMACHeader:            c.AuthHMACHeader,
		AuthHMACPrefix:            c.AuthHMACPrefix,
		AuthHMACEncoding:          c.AuthHMACEncoding,
		AuthHMACTimestampHeader:   c.AuthHMACTimestampHeader,
		SenderProfile:             c.SenderProfile,
		SenderDeadline:            c.SenderDeadline,
		SenderRetryWindow:         c.SenderRetryWindow,
		MinSenderRetryWindow:      c.MinSenderRetryWindow,
		AckTimeout:                c.AckTimeout,
		SuccessStatus:             c.SuccessStatus,
		MaxBodyBytes:              c.MaxBodyBytes,
		MaxPending:                c.MaxPending,
		MaxPendingBytes:           c.MaxPendingBytes,
		MaxRequestsPerSecondPerIP: c.MaxRequestsPerSecondPerIP,
		BatchMode:                 c.BatchMode,
		ShutdownGrace:             c.ShutdownGrace,
		DedupWindow:               c.DedupWindow,
		DedupMaxKeys:              c.DedupMaxKeys,
		IdempotencyHeader:         c.IdempotencyHeader,
		MetadataHeaders:           c.MetadataHeaders,
	}
}
