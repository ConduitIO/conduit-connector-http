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

package http

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"text/template"
	"time"

	"github.com/Masterminds/sprig/v3"
	"github.com/conduitio-labs/conduit-connector-http/internal/delivery"
	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/preset"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Destination struct {
	sdk.UnimplementedDestination

	config  DestinationConfig
	header  http.Header
	urlTmpl *template.Template
	del     *delivery.Deliverer
	// pw writes through the configured preset; nil without one.
	pw          *preset.Writer
	connectorID string
}

func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

type DestinationConfig struct {
	sdk.DefaultDestinationMiddleware

	Config

	// URL is a Go template expression for the URL used in the HTTP request, using Go [templates](https://pkg.go.dev/text/template).
	// The value provided to the template is [opencdc.Record](https://conduitdata.io/docs/using/opencdc-record),
	// so the template has access to all its fields (e.g. .Position, .Key, .Metadata, and so on). We also inject all template functions provided by [sprig](https://masterminds.github.io/sprig/)
	// to make it easier to write templates.
	URL string `json:"url" validate:"required"`

	// HTTP method to use in the request
	Method string `default:"POST" validate:"inclusion=POST|PUT|DELETE|PATCH"`

	// RecordHeaders adds the record's identity to every request, so the
	// receiver can tell which record a request is about and what happened to
	// it: the header `X-Conduit-Operation` (create, update, delete or snapshot)
	// and, when the record has a key, `X-Conduit-Key` (the key's bytes, base64
	// encoded; a structured key is its JSON encoding). The request body is not
	// changed, so a delete arrives with an empty body and these headers. Keys
	// appear in request headers, which proxies and servers may log, and a very
	// large key can exceed a server's header size limit. If you turn this off, a
	// record without a payload.after body (a delete) cannot be sent with POST,
	// PUT or PATCH and the write fails instead, because the request would carry
	// neither a body nor a key.
	RecordHeaders bool `json:"recordHeaders" default:"true"`

	// RequestTimeout bounds one request end to end (connect, send, response
	// headers and body). A receiver that accepts the connection and never
	// answers fails the write after this long instead of stalling the pipeline.
	RequestTimeout time.Duration `json:"requestTimeout" default:"30s"`

	// FollowRedirects follows redirects (up to 10) that stay on the configured
	// scheme, host and port. Off by default: a redirect to a POST is not proof
	// the receiver kept the record, so a 3xx fails with `http.destination.redirect`.
	FollowRedirects bool `json:"followRedirects"`

	// AcceptStatus lists extra 2xx statuses that count as delivered, for
	// receivers that answer 202 after durably queueing. Only 200, 201 and 204
	// are delivered by default: any other 2xx fails with
	// `http.destination.unexpected_2xx`, because "accepted" is not proof the
	// receiver kept the record.
	AcceptStatus []int `json:"acceptStatus"`

	// MaxRetries is how many times a request is retried after a transient
	// failure (408, 425, 429, 500, 502, 503, 504, or a transport error), with
	// exponential backoff, honoring Retry-After. Zero disables retries.
	MaxRetries int `json:"maxRetries" default:"5"`

	// RetryBudget bounds the whole delivery of one request, waits included.
	// A Retry-After that does not fit in what is left ends the retries and
	// fails the write, so the pipeline's error policy applies.
	RetryBudget time.Duration `json:"retryBudget" default:"60s"`

	// IdempotencyHeader names the header that carries the idempotency key on
	// POST and PATCH requests. The key is the same on every retry of one
	// delivery. It only helps if the receiver honors it: the destination never
	// claims exactly-once. With idempotencyKeyEnabled off no key is sent, and a
	// POST or PATCH that ends with an unknown outcome (the request was sent, no
	// answer came) is not retried, because a retry could apply the record twice.
	IdempotencyHeader string `json:"idempotencyHeader" default:"Idempotency-Key"`

	// IdempotencyKeyEnabled turns the idempotency key on (default). Turn it off
	// for a receiver that rejects unknown headers; a POST or PATCH that ends
	// with an unknown outcome is then not retried (see idempotencyHeader).
	IdempotencyKeyEnabled bool `json:"idempotencyKeyEnabled" default:"true"`

	// AllowHosts narrows where the destination may connect: the url's host
	// must be in this list. The url template may vary the path and query only,
	// and the scheme, host and port after evaluation must equal the url's.
	AllowHosts []string `json:"allowHosts"`

	// BatchMode sends one request per Conduit batch instead of one per record:
	// `ndjson` (one payload.after per line) or `json-array`. The receiver gives
	// no per-record result, so a failed request fails the whole batch and the
	// SDK retries or fails it as a unit. The url cannot be a template in this
	// mode and records without payload.after (deletes) are refused.
	BatchMode string `json:"batchMode" default:"none" validate:"inclusion=none|ndjson|json-array"`

	// LegacyStatusHandling restores the previous status handling for two minor
	// releases: any status below 400 is success (including 202 and, with
	// redirects followed within the configured host, 3xx), any 4xx or 5xx fails
	// without retry. Timeouts, host pinning and the idempotency key stay on.
	//
	// Deprecated: it will be removed; set acceptStatus instead.
	LegacyStatusHandling bool `json:"legacyStatusHandling"`

	// Preset names a receiver profile that fixes the request shape, batch
	// limits, auth, response classification and what a success response
	// means: `none` (plain HTTP, the default) or `splunk-hec` (Splunk HTTP
	// Event Collector). With a preset, url is the receiver's base url
	// (scheme, host, port and an optional path prefix), the preset sends one
	// request per batch of up to 1000 records or 1 MiB, and method,
	// batchMode, acceptStatus, followRedirects, legacyStatusHandling and
	// params cannot be set.
	Preset string `json:"preset" default:"none" validate:"inclusion=none|splunk-hec"`

	// AuthToken is the receiver's token for a preset (for splunk-hec, the HEC
	// token, sent as `Authorization: Splunk <token>`).
	AuthToken string `json:"auth.token"`

	// SplunkAck is what counts as written for splunk-hec. `indexer` (default)
	// waits for HEC indexer acknowledgment: a record is written when the ack
	// id of its request reports true, which needs indexer acknowledgment
	// (useACK) on the token and is available in Splunk Enterprise only.
	// `accepted` counts HEC's 200, which means HEC queued the data, not that
	// it was indexed: records can be lost if Splunk fails before indexing
	// them. Name it only for a HEC without indexer acknowledgment (Splunk
	// Cloud).
	SplunkAck string `json:"splunk.ack" default:"indexer" validate:"inclusion=indexer|accepted"`

	// SplunkAckTimeout is how long a request waits for its ack id to report
	// true before it is sent again (at-least-once: the resend may duplicate
	// events in Splunk). After maxRetries resends the write fails with
	// `http.preset.ack_timeout`.
	SplunkAckTimeout time.Duration `json:"splunk.ack.timeout" default:"2m"`

	// SplunkAckPollInterval is the longest wait between two acknowledgment
	// polls. Polls start after 50 ms and back off to it.
	SplunkAckPollInterval time.Duration `json:"splunk.ack.pollInterval" default:"1s"`

	// SplunkIndex sets the index of every event (empty: the token's default).
	SplunkIndex string `json:"splunk.index"`
	// SplunkSource sets the source of every event.
	SplunkSource string `json:"splunk.source"`
	// SplunkSourcetype sets the sourcetype of every event.
	SplunkSourcetype string `json:"splunk.sourcetype"`
	// SplunkHost sets the host of every event.
	SplunkHost string `json:"splunk.host"`
}

const (
	// HeaderOperation carries the record's operation when RecordHeaders is set.
	HeaderOperation = "X-Conduit-Operation"
	// HeaderKey carries the base64 encoded record key when RecordHeaders is set.
	HeaderKey = "X-Conduit-Key"
)

// testConnectorID stands in for the connector id Conduit supplies, in this
// package's tests only. It is never set in production.
var testConnectorID string

// Stable error codes of the destination, raised by internal/delivery.
const (
	CodeDestRedirect           = delivery.CodeRedirect
	CodeDestUnexpected2xx      = delivery.CodeUnexpected2xx
	CodeDestHostChanged        = delivery.CodeHostChanged
	CodeDestHostTemplated      = delivery.CodeHostTemplated
	CodeDestRejected           = delivery.CodeRejected
	CodeDestRetriesExhausted   = delivery.CodeRetriesExhausted
	CodeDestUnknownOutcome     = delivery.CodeUnknownOutcome
	CodeDestBatchRecord        = delivery.CodeBatchRecord
	CodeDestConnectorIDMissing = delivery.CodeConnectorIDMissing
)

func destErr(code, path, fix, format string, args ...any) *httpcore.Error {
	return &httpcore.Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}

func (c *DestinationConfig) Validate(ctx context.Context) error {
	var errs []error
	var err error

	if err = c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		errs = append(errs, err)
	}

	// Custom validations
	hdr, err := c.getHeader()
	if err != nil {
		errs = append(errs, fmt.Errorf("invalid header config: %w", err))
	}
	for name, vals := range hdr {
		for _, v := range vals {
			if err := httpcore.ValidateHeader(name, v); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if c.hasURLTemplate() {
		_, err = template.New("").Funcs(sprig.FuncMap()).Parse(c.URL)
		if err != nil {
			errs = append(errs, fmt.Errorf("error while parsing the URL template: %w", err))
		}
		if c.BatchMode != batchNone {
			errs = append(errs, destErr(httpcore.CodeConfigInvalid, "url", "use a fixed url in batch mode",
				"batchMode %s sends one request for many records and cannot use a url template", c.BatchMode))
		}
	}
	if err := c.checkHost(); err != nil {
		errs = append(errs, err)
	}
	if err := httpcore.ValidateAcceptStatus(c.AcceptStatus); err != nil {
		errs = append(errs, err)
	}
	if c.RequestTimeout <= 0 {
		errs = append(errs, destErr(httpcore.CodeConfigInvalid, "requestTimeout", "use a positive duration such as 30s",
			"requestTimeout %s would disable the timeout", c.RequestTimeout))
	}
	if c.MaxRetries < 0 || c.RetryBudget < 0 {
		errs = append(errs, destErr(httpcore.CodeConfigInvalid, "maxRetries", "use zero or a positive value",
			"maxRetries and retryBudget cannot be negative"))
	}
	if c.IdempotencyHeader != "" {
		if err := httpcore.ValidateHeader(c.IdempotencyHeader, ""); err != nil {
			errs = append(errs, destErr(httpcore.CodeConfigInvalid, "idempotencyHeader", "use a valid header name", "%v", err))
		}
	}
	errs = append(errs, c.validatePreset(hdr)...)

	return errors.Join(errs...)
}

// checkHost refuses a url whose scheme, host or port is templated, and pins
// the literal one. The pin (and its allowHosts narrowing) is rebuilt in Open.
func (c *DestinationConfig) checkHost() error {
	authority, ok := literalAuthority(c.URL)
	scheme, _, _ := strings.Cut(c.URL, "://")
	if strings.Contains(scheme, "{{") || strings.Contains(scheme, "}}") || strings.HasPrefix(strings.TrimSpace(c.URL), "{{") {
		return destErr(CodeDestHostTemplated, "url",
			"keep scheme, host and port literal; template the path and query only",
			"the url template varies the scheme, which would let record data choose where it is sent")
	}
	if !ok {
		return destErr(httpcore.CodeConfigInvalid, "url", "use an absolute http or https url", "url %q is not absolute", redactURL(c.URL))
	}
	if strings.Contains(authority, "{{") || strings.Contains(authority, "}}") {
		return destErr(CodeDestHostTemplated, "url",
			"keep scheme, host and port literal; template the path and query only",
			"the url template varies the host, which would let record data choose where it is sent")
	}
	_, err := httpcore.NewHostPin(c.schemeHostOf(authority), c.AllowHosts)
	return err
}

func (c *DestinationConfig) schemeHostOf(authority string) string {
	scheme, _, _ := strings.Cut(c.URL, "://")
	return scheme + "://" + authority
}

// literalAuthority returns the part of the url between "://" and the first of
// "/", "?", "#" without evaluating any template.
func literalAuthority(raw string) (string, bool) {
	_, rest, ok := strings.Cut(raw, "://")
	if !ok || rest == "" {
		return "", false
	}
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	return rest, rest != ""
}

func redactURL(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.User != nil {
		u.User = url.User("redacted")
		return u.String()
	}
	return raw
}

func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

func (d *Destination) Open(ctx context.Context) error {
	authority, _ := literalAuthority(d.config.URL)
	pin, err := httpcore.NewHostPin(d.config.schemeHostOf(authority), d.config.AllowHosts)
	if err != nil {
		return err
	}
	if d.config.Preset != presetNone {
		return d.openPreset(ctx, pin)
	}
	idemHeader := d.config.IdempotencyHeader
	if !d.config.IdempotencyKeyEnabled {
		idemHeader = ""
	}
	connectorID := sdk.ConnectorIDFromContext(ctx)
	if connectorID == "" {
		connectorID = testConnectorID // empty outside tests
	}
	if connectorID == "" && idemHeader != "" {
		// The key is namespaced by the connector id. Without one two connectors
		// could send the same key for different records, and a receiver that
		// honors it would drop one: stop, do not invent a namespace.
		return destErr(delivery.CodeConnectorIDMissing, "idempotencyKeyEnabled",
			"run the connector through Conduit (it supplies the id), or set idempotencyKeyEnabled to false",
			"no connector id in the context, so no idempotency key can be namespaced")
	}
	d.del = delivery.New(delivery.Config{
		Method: d.config.Method, Timeout: d.config.RequestTimeout, FollowRedirects: d.config.FollowRedirects,
		AcceptStatus: d.config.AcceptStatus, MaxRetries: d.config.MaxRetries, RetryBudget: d.config.RetryBudget,
		IdempotencyHeader: idemHeader,
		Legacy:            d.config.LegacyStatusHandling, Pin: pin, ConnectorID: connectorID,
		Jitter: func() float64 { return 0.5 + rand.Float64()/2 }, //nolint:gosec // backoff jitter, not security
	})
	if d.config.LegacyStatusHandling {
		sdk.Logger(ctx).Warn().Msg("legacyStatusHandling is deprecated and will be removed: any status below 400 is treated as delivered, including 202. Set acceptStatus instead.")
	}

	// ignore errors (these were already validated in Validate())
	d.header, _ = d.config.getHeader()

	if d.config.hasURLTemplate() {
		d.urlTmpl, _ = template.New("").Funcs(sprig.FuncMap()).Parse(d.config.URL)
	}

	// check connection
	if d.config.ValidateConnection {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, d.config.URL, nil)
		if err != nil {
			return fmt.Errorf("error creating HTTP request %q: %w", redactURL(d.config.URL), err)
		}
		req.Header = d.header
		resp, err := d.del.Client().Do(req)
		if err != nil {
			return fmt.Errorf("error pinging URL %q: %w", redactURL(d.config.URL), err)
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("invalid response status code: (%d) %s", resp.StatusCode, http.StatusText(resp.StatusCode))
		}
	}

	return nil
}

// Write returns only after the last request for those records has its
// classified success (invariant 1): the SDK acks a record upstream when Write
// reports it written, so "written" means the receiver answered 200, 201, 204
// or an accepted status. In per-record mode a failure at record i returns i
// (the prefix contract); in batch mode a failure returns 0 for the whole batch.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	if d.pw != nil {
		return d.pw.Write(ctx, records)
	}
	if d.config.BatchMode != batchNone {
		if err := d.sendBatch(ctx, records); err != nil {
			return 0, err
		}
		return len(records), nil
	}
	for i, rec := range records {
		err := d.sendRequest(ctx, rec)
		if err != nil {
			return i, err
		}
	}
	return len(records), nil
}

func (d *Destination) getURL(rec opencdc.Record) (string, error) {
	URL, err := d.EvaluateURL(rec)
	if err != nil {
		return "", err
	}
	URL, err = d.config.addParamsToURL(URL)
	if err != nil {
		return "", err
	}
	return URL, nil
}

func (d *Destination) EvaluateURL(rec opencdc.Record) (string, error) {
	if d.urlTmpl == nil {
		return d.config.URL, nil
	}
	var b bytes.Buffer
	err := d.urlTmpl.Execute(&b, rec)
	if err != nil {
		return "", fmt.Errorf("error while evaluating URL template: %w", err)
	}
	u, err := url.Parse(b.String())
	if err != nil {
		return "", fmt.Errorf("error parsing URL: %w", err)
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return "", fmt.Errorf("error parsing URL query: %w", err)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (d *Destination) sendRequest(ctx context.Context, record opencdc.Record) error {
	var payload []byte
	// A nil or empty After means the record has nothing to send as a body.
	if record.Payload.After != nil && len(record.Payload.After.Bytes()) > 0 {
		payload = record.Payload.After.Bytes()
	} else if d.config.Method != http.MethodDelete && !d.config.RecordHeaders {
		// A record without a payload.after body is a delete. Sending it would
		// produce an empty request with no key, which the receiver cannot
		// attribute to any record, so the delete would be lost without an error.
		// Fail instead. A DELETE request has no body by design, and with
		// RecordHeaders the request names the record.
		return fmt.Errorf("record has no payload.after (operation %q) and would be sent as an empty %s "+
			"request that identifies no record: set recordHeaders to true to send its key and operation, "+
			"or drop deletes upstream", record.Operation, d.config.Method)
	}
	URL, err := d.getURL(record)
	if err != nil {
		return err
	}
	header := d.header
	if d.config.RecordHeaders {
		// Per request copy: d.header is shared by every request.
		header = recordHeaders(d.header, record)
	}
	return d.del.Deliver(ctx, URL, header, payload, d.del.Key(record))
}

func (d *Destination) sendBatch(ctx context.Context, records []opencdc.Record) error {
	if len(records) == 0 {
		return nil
	}
	var body bytes.Buffer
	if d.config.BatchMode == batchJSONArray {
		body.WriteByte('[')
	}
	for i, rec := range records {
		if rec.Payload.After == nil || len(rec.Payload.After.Bytes()) == 0 {
			return destErr(delivery.CodeBatchRecord, "batchMode", "drop deletes upstream or use batchMode none",
				"record %d (operation %q) has no payload.after and cannot go into a batch body", i, rec.Operation)
		}
		p := rec.Payload.After.Bytes()
		switch d.config.BatchMode {
		case batchNDJSON:
			if bytes.ContainsAny(p, "\n\r") {
				return destErr(delivery.CodeBatchRecord, "batchMode", "compact the payload to one line or use json-array",
					"record %d has a line break in its payload, which ndjson cannot carry", i)
			}
			body.Write(p)
			body.WriteByte('\n')
		default:
			if i > 0 {
				body.WriteByte(',')
			}
			body.Write(p)
		}
	}
	if d.config.BatchMode == batchJSONArray {
		body.WriteByte(']')
	}
	header := d.header.Clone()
	if header == nil {
		header = http.Header{}
	}
	return d.del.Deliver(ctx, d.config.URL, header, body.Bytes(), d.del.BatchKey(records))
}

// recordHeaders returns a copy of base with the record's operation and key.
func recordHeaders(base http.Header, record opencdc.Record) http.Header {
	h := base.Clone()
	if h == nil {
		h = http.Header{}
	}
	h.Set(HeaderOperation, record.Operation.String())
	h.Del(HeaderKey) // never inherit a configured value for another record's key
	if key := delivery.KeyBytes(record.Key); len(key) > 0 {
		h.Set(HeaderKey, base64.StdEncoding.EncodeToString(key))
	}
	return h
}

func (d *Destination) Teardown(ctx context.Context) error {
	if d.del != nil {
		d.del.CloseIdleConnections()
	}
	if d.pw != nil {
		forgetAckMode(d.connectorID, d.config.Preset)
	}
	return nil
}

func (c *DestinationConfig) hasURLTemplate() bool {
	return strings.Contains(c.URL, "{{") || strings.Contains(c.URL, "}}")
}
