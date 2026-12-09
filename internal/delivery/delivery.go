// Copyright © 2024 Meroxa, Inc.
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

// Package delivery sends one HTTP request for a record or a batch until it is
// delivered or fails for good. It is the destination's data path.
//
// # Invariants
//
//   - Invariant 1: Deliver returns nil only for a response that the status
//     table classifies as delivered (200, 201, 204, or a 2xx the operator
//     listed in AcceptStatus). The SDK acks a record upstream when Write
//     reports it written, so nothing else may count as written.
//   - Invariant 3: a request that was sent and got no answer is retried only
//     when a retry cannot apply the record twice (PUT, DELETE, or POST and
//     PATCH carrying the same idempotency key); otherwise it fails with a
//     coded error. No path drops a record without an error.
//   - A record never chooses where it is sent: scheme, host and port after the
//     URL template is evaluated must equal the configured ones.
//
// # Relationships
//
// It builds on internal/httpcore (client, status table, retry policy, host
// pin) and is used by the connector's Destination.
package delivery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Stable error codes of the destination. Codes are API: never renamed.
const (
	// CodeRedirect: the receiver answered 3xx and redirects are not followed.
	CodeRedirect = httpcore.CodeRedirect
	// CodeUnexpected2xx: a 2xx that is not proof of durable handling.
	CodeUnexpected2xx = httpcore.CodeUnexpected2xx
	// CodeHostChanged: the evaluated url left the configured scheme, host, port.
	CodeHostChanged = httpcore.CodeHostChanged
	// CodeHostTemplated: the url template varies the scheme, host or port.
	CodeHostTemplated = "http.destination.host_templated"
	// CodeRejected: the receiver refused the record (4xx or an untried 5xx).
	CodeRejected = "http.destination.rejected"
	// CodeRetriesExhausted: transient failures outlasted maxRetries or retryBudget.
	CodeRetriesExhausted = "http.destination.retries_exhausted"
	// CodeUnknownOutcome: the request was sent and no answer came, and a
	// retry could apply the record twice.
	CodeUnknownOutcome = "http.destination.unknown_outcome"
	// CodeBatchRecord: a record cannot go into a batch body.
	CodeBatchRecord = "http.destination.batch_record_unsupported"
)

func errf(code, path, fix, format string, args ...any) *httpcore.Error {
	return &httpcore.Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}

// Config configures a Deliverer.
type Config struct {
	Method            string
	Timeout           time.Duration
	FollowRedirects   bool
	AcceptStatus      []int
	MaxRetries        int
	RetryBudget       time.Duration
	IdempotencyHeader string
	// KeyFrom is "position" (default) or "key".
	KeyFrom string
	// Legacy restores "status below 400 is success, 4xx and 5xx fail untried".
	Legacy bool
	Pin    *httpcore.HostPin
	// ConnectorID namespaces the idempotency key.
	ConnectorID string

	// Jitter, Sleep and Now are replaced in tests.
	Jitter func() float64
	Sleep  func(ctx context.Context, d time.Duration) error
	Now    func() time.Time
}

// Stats counts what a Deliverer did.
type Stats struct {
	Retries, RetryAfterHonored, UnknownOutcome, RedirectsRefused, HostChanged int64
}

// Deliverer sends requests. It is safe for concurrent use.
type Deliverer struct {
	cfg    Config
	client *http.Client
	retry  httpcore.RetryPolicy
	stats  struct {
		retries, retryAfterHonored, unknownOutcome, redirectsRefused, hostChanged atomic.Int64
	}
	sleep func(ctx context.Context, d time.Duration) error
	now   func() time.Time
}

// New returns a Deliverer.
func New(cfg Config) *Deliverer {
	follow := cfg.FollowRedirects || cfg.Legacy
	d := &Deliverer{
		cfg:    cfg,
		client: httpcore.NewClient(httpcore.ClientConfig{Timeout: cfg.Timeout, FollowRedirects: follow, Pin: cfg.Pin}),
		retry:  httpcore.RetryPolicy{MaxRetries: cfg.MaxRetries, Budget: cfg.RetryBudget, Jitter: cfg.Jitter},
		sleep:  cfg.Sleep,
		now:    cfg.Now,
	}
	if d.sleep == nil {
		d.sleep = sleepCtx
	}
	if d.now == nil {
		d.now = time.Now
	}
	return d
}

// Client returns the HTTP client (the connection check uses it).
func (d *Deliverer) Client() *http.Client { return d.client }

// Stats returns a snapshot of the counters.
func (d *Deliverer) Stats() Stats {
	return Stats{d.stats.retries.Load(), d.stats.retryAfterHonored.Load(), d.stats.unknownOutcome.Load(),
		d.stats.redirectsRefused.Load(), d.stats.hostChanged.Load()}
}

// CloseIdleConnections releases pooled connections.
func (d *Deliverer) CloseIdleConnections() { d.client.CloseIdleConnections() }

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// KeyBytes returns the key's bytes, or nil when the record has no key. A nil
// key, an empty raw key and a nil or empty structured key all mean "no key", so
// the receiver never sees an empty header value or the encoding of JSON null.
func KeyBytes(key opencdc.Data) []byte {
	switch k := key.(type) {
	case nil:
		return nil
	case opencdc.StructuredData:
		if len(k) == 0 {
			return nil
		}
	}
	return key.Bytes()
}

// BatchKey derives the idempotency key of a batch from its records' positions
// (and the payload of any record that has none).
func (d *Deliverer) BatchKey(records []opencdc.Record) string {
	h := sha256.New()
	for _, rec := range records {
		fmt.Fprintf(h, "%d:", len(rec.Position))
		h.Write(rec.Position)
		if len(rec.Position) == 0 && rec.Payload.After != nil {
			p := rec.Payload.After.Bytes()
			fmt.Fprintf(h, "%d:", len(p))
			h.Write(p)
		}
	}
	return d.cfg.ConnectorID + ":" + hex.EncodeToString(h.Sum(nil))
}

// idempotent reports whether a request with an unknown outcome may be sent
// again: PUT and DELETE by method, POST and PATCH when they carry the
// idempotency key.
func (d *Deliverer) idempotent() bool {
	switch d.cfg.Method {
	case http.MethodPut, http.MethodDelete:
		return true
	default:
		return d.cfg.IdempotencyHeader != ""
	}
}

// Key derives the key of one delivery. It does not change between
// retries of the same record.
func (d *Deliverer) Key(rec opencdc.Record) string {
	h := sha256.New()
	write := func(b []byte) {
		fmt.Fprintf(h, "%d:", len(b)) // length prefix: no two field splits collide
		h.Write(b)
	}
	k := KeyBytes(rec.Key)
	switch {
	case d.cfg.KeyFrom == "key" && len(k) > 0:
		write([]byte("key"))
		write([]byte(rec.Operation.String()))
		write(k)
		if rec.Payload.After != nil {
			write(rec.Payload.After.Bytes())
		}
	case len(rec.Position) > 0:
		write(rec.Position)
	default:
		// A record without a position would otherwise share one key with every
		// other such record, and a receiver that honors the key would drop them.
		write([]byte("content"))
		write([]byte(rec.Operation.String()))
		write(k)
		if rec.Payload.After != nil {
			write(rec.Payload.After.Bytes())
		}
	}
	return d.cfg.ConnectorID + ":" + hex.EncodeToString(h.Sum(nil))
}

// attemptResult is what one request attempt learned.
type attemptResult struct {
	status        int
	header        http.Header
	err           error
	requestSent   bool // the request was fully written to the connection
	retryAfter    time.Duration
	hasRetryAfter bool
}

// Deliver sends one request until it is delivered or fails for good.
// Invariant 1: it returns nil only for a response classified as delivered.
func (d *Deliverer) Deliver(ctx context.Context, rawURL string, header http.Header, payload []byte, key string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("error parsing URL: %w", err)
	}
	// Host pinning: the url template may vary path and query only. A record
	// must never choose where it is sent.
	// guard: destination-host-pin tests=^TestDestination_HostPinned$ pkgs=./
	if err := d.cfg.Pin.Check(u); err != nil {
		d.stats.hostChanged.Add(1)
		return err
	}
	for name, vals := range header {
		for _, v := range vals {
			if err := httpcore.ValidateHeader(name, v); err != nil {
				return err
			}
		}
	}
	if d.cfg.IdempotencyHeader != "" && (d.cfg.Method == http.MethodPost || d.cfg.Method == http.MethodPatch) {
		header = header.Clone()
		if header == nil {
			header = http.Header{}
		}
		header.Set(d.cfg.IdempotencyHeader, key)
	}

	start := d.now()
	for attempt := 0; ; attempt++ {
		res := d.attempt(ctx, rawURL, header, payload)
		if err := ctx.Err(); err != nil && res.err != nil {
			return fmt.Errorf("sending request: %w", err)
		}
		class, lastErr, fatal := d.outcome(res)
		if fatal != nil {
			return fatal
		}
		if class == httpcore.ClassDelivered {
			return nil
		}
		if err := d.refusal(class, res.status); err != nil {
			return err
		}

		// Transient: wait and try again, within the count and the budget.
		wait, ok := d.retry.Next(attempt, d.now().Sub(start), res.retryAfter, res.hasRetryAfter)
		if !ok {
			return &httpcore.Error{Code: CodeRetriesExhausted, Path: "maxRetries",
				Msg: fmt.Sprintf("gave up after %d retries within %s", attempt, d.now().Sub(start).Round(time.Millisecond)),
				Fix: "raise maxRetries or retryBudget, or fix the receiver", Err: lastErr}
		}
		d.stats.retries.Add(1)
		if res.hasRetryAfter {
			d.stats.retryAfterHonored.Add(1)
		}
		if err := d.sleep(ctx, wait); err != nil {
			return fmt.Errorf("waiting to retry: %w", err)
		}
	}
}

// outcome turns one attempt into a class and the error to report if retries
// run out. A non-nil fatal ends the delivery at once.
func (d *Deliverer) outcome(res attemptResult) (class httpcore.Class, lastErr, fatal error) {
	switch {
	case res.err != nil && !res.requestSent:
		// Failed before the request was written (connect, TLS): the receiver
		// cannot have seen it, so a retry is always safe.
		return httpcore.ClassRetry, fmt.Errorf("sending request: %w", res.err), nil
	case res.err != nil:
		// Sent, no answer: the receiver may or may not have the record.
		d.stats.unknownOutcome.Add(1)
		// Invariant 3: a retry of a non-idempotent request could apply the
		// record twice; fail with a coded error instead.
		// guard: destination-unknown-outcome tests=^TestDestination_UnknownOutcomeIsNotRetriedWithoutKey$ pkgs=./
		if !d.idempotent() {
			return 0, nil, errf(CodeUnknownOutcome, "idempotencyKeyEnabled",
				"leave idempotencyKeyEnabled on so the retry carries the same key, or use PUT",
				"the request was sent and no answer came (%v); a %s without an idempotency key is not retried because it could apply the record twice",
				res.err, d.cfg.Method)
		}
		return httpcore.ClassRetry, fmt.Errorf("no answer after the request was sent: %w", res.err), nil
	default:
		return d.classify(res.status), fmt.Errorf("receiver answered %d %s", res.status, http.StatusText(res.status)), nil
	}
}

// refusal returns the coded error for a class that must stop the delivery, or
// nil for a transient class (which the caller retries).
func (d *Deliverer) refusal(class httpcore.Class, status int) error {
	// Invariant 1: nothing but a delivered class is written. A 2xx that is
	// not proof of handling, a redirect and a permanent refusal each stop
	// here with a coded error; none of them may fall through to a retry,
	// which would hide the receiver's answer.
	// guard: destination-unexpected-2xx tests=^TestDestination_Unexpected2xxIsNotDelivered$ pkgs=./
	if class == httpcore.ClassUnexpected2xx {
		return errf(CodeUnexpected2xx, "acceptStatus",
			fmt.Sprintf("add %d to acceptStatus if the receiver answers it after durably queueing the record", status),
			"receiver answered %d, which is not proof it kept the record", status)
	}
	// guard: destination-redirect-not-success tests=^TestDestination_RedirectIsNotDelivered$ pkgs=./
	if class == httpcore.ClassRedirect {
		d.stats.redirectsRefused.Add(1)
		return errf(CodeRedirect, "url", "point url at the final location or set followRedirects",
			"receiver answered %d and redirects are not followed", status)
	}
	// guard: destination-permanent-not-retried tests=^TestDestination_PermanentRefusalIsNotRetried$ pkgs=./
	if class == httpcore.ClassPermanent {
		return errf(CodeRejected, "url", "fix the record or the receiver; the record is not retried",
			"receiver rejected the record with %d %s", status, http.StatusText(status))
	}

	return nil
}

// classify maps a status to a class, honoring legacyStatusHandling.
func (d *Deliverer) classify(status int) httpcore.Class {
	if d.cfg.Legacy {
		if status < 400 {
			return httpcore.ClassDelivered
		}
		return httpcore.ClassPermanent
	}
	return httpcore.ClassifyStatus(status, d.cfg.AcceptStatus)
}

// attempt performs one request. A fresh request is built each time so the body
// is re-sent from the start.
func (d *Deliverer) attempt(ctx context.Context, rawURL string, header http.Header, payload []byte) attemptResult {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	var sent atomic.Bool
	trace := &httptrace.ClientTrace{WroteRequest: func(i httptrace.WroteRequestInfo) {
		if i.Err == nil {
			sent.Store(true)
		}
	}}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), d.cfg.Method, rawURL, body)
	if err != nil {
		return attemptResult{err: fmt.Errorf("error creating HTTP %s request: %w", d.cfg.Method, err)}
	}
	req.Header = header.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return attemptResult{err: err, requestSent: sent.Load()}
	}
	defer resp.Body.Close()
	// Drain a little so the connection can be reused; never keep the body.
	_, _ = io.CopyN(io.Discard, resp.Body, 4<<10)
	res := attemptResult{status: resp.StatusCode, header: resp.Header, requestSent: true}
	if v := resp.Header.Get("Retry-After"); v != "" {
		res.retryAfter, res.hasRetryAfter = httpcore.ParseRetryAfter(v, d.now())
	}
	return res
}
