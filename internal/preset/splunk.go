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

package preset

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
)

// NameSplunkHEC is the configuration name of the Splunk HTTP Event Collector preset.
const NameSplunkHEC = "splunk-hec"

// Splunk ack modes (`splunk.ack`).
const (
	// SplunkAckIndexer waits for indexer acknowledgment (the default).
	SplunkAckIndexer = "indexer"
	// SplunkAckAccepted treats HEC's 200 as written: HEC queued the data, it
	// is not yet indexed (decision D3: named opt-in only).
	SplunkAckAccepted = "accepted"
)

// HEC response codes, as Splunk Enterprise 10.6.2.5 returns them (verified
// against splunk/splunk:10.6.2 in a container, 2026-12-14; see the PR that
// added this preset). Codes 8, 9 and 18 to 20 were not provoked; their texts
// are in the splunkd binary and they are read as transient.
var (
	// splunkConfigCodes concern the request or the configuration, not one
	// event: 1 token disabled, 2 token required, 3 invalid authorization,
	// 4 invalid token, 7 incorrect index, 10 data channel missing,
	// 11 invalid data channel, 14 ACK is disabled, 16 query string
	// authorization not enabled.
	splunkConfigCodes = map[int]bool{1: true, 2: true, 3: true, 4: true, 7: true, 10: true, 11: true, 14: true, 16: true}
	// splunkEventCodes concern one event's data and come with a 0-based
	// invalid-event-number: 6 invalid data format, 12 event field required,
	// 13 event field cannot be blank, 15 error in handling indexed fields.
	splunkEventCodes = map[int]bool{6: true, 12: true, 13: true, 15: true}
	// splunkRetryCodes are transient: 8 internal server error, 9 server is
	// busy, 18 to 20 HEC unhealthy (queues full, ack service unavailable).
	splunkRetryCodes = map[int]bool{8: true, 9: true, 18: true, 19: true, 20: true}
)

// SplunkConfig configures the splunk-hec preset.
type SplunkConfig struct {
	// BaseURL is the HEC base, scheme://host:port with an optional path prefix.
	BaseURL string
	Token   string
	// Ack is SplunkAckIndexer or SplunkAckAccepted.
	Ack                             string
	Index, Source, Sourcetype, Host string
	// Channel is the HEC channel GUID; empty generates one.
	Channel string
}

// Splunk is the splunk-hec preset.
type Splunk struct {
	cfg                         SplunkConfig
	eventURL, ackURL, healthURL string

	mu      sync.Mutex
	channel string
}

// NewSplunk returns the splunk-hec preset.
func NewSplunk(cfg SplunkConfig) (*Splunk, error) {
	switch cfg.Ack {
	case SplunkAckIndexer, SplunkAckAccepted:
	default:
		return nil, errf("http.config.invalid", "splunk.ack", "use indexer or accepted", "unknown splunk.ack %q", cfg.Ack)
	}
	if cfg.Token == "" {
		return nil, errf("http.config.invalid", "auth.token", "set the HEC token", "splunk-hec needs auth.token")
	}
	if cfg.Channel == "" {
		cfg.Channel = newGUID()
	}
	base := strings.TrimRight(cfg.BaseURL, "/")
	return &Splunk{
		cfg:       cfg,
		channel:   cfg.Channel,
		eventURL:  base + "/services/collector/event",
		ackURL:    base + "/services/collector/ack",
		healthURL: base + "/services/collector/health",
	}, nil
}

// Channel returns the HEC channel GUID this preset sends on.
func (s *Splunk) Channel() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.channel
}

// NewSession moves to a new channel GUID. HEC ack ids are per channel, so no
// ack id of the old channel can be confused with one of the new.
func (s *Splunk) NewSession() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.channel = newGUID()
}

func (s *Splunk) Name() string { return NameSplunkHEC }

func (s *Splunk) AckClass() AckClass {
	if s.cfg.Ack == SplunkAckAccepted {
		return AckAccepted
	}
	return AckAsync
}

// Limits: Splunk's default max_content_length is 838860800 bytes (read from
// limits.conf [http_input] in 10.6.2.5); 1 MiB and 1000 events keep a resend
// small and a confirmation timely.
func (s *Splunk) Limits() Limits { return Limits{MaxRecords: 1000, MaxBytes: 1 << 20} }

// hecEvent is one event of the /services/collector/event body. Event is
// always present and never null: HEC 10.6.2.5 answers 200 Success, and the ack
// id turns true, for a batch where an object has no "event" field, and indexes
// neither that object nor (in one case observed) the events after it. Owning
// the envelope is what keeps that silent drop out of reach.
type hecEvent struct {
	Event      json.RawMessage `json:"event"`
	Index      string          `json:"index,omitempty"`
	Source     string          `json:"source,omitempty"`
	Sourcetype string          `json:"sourcetype,omitempty"`
	Host       string          `json:"host,omitempty"`
}

// Encode wraps the record's payload.after in a HEC event. A JSON payload is
// sent as JSON; UTF-8 text is sent as a JSON string. Anything else is refused:
// HEC events are JSON, and replacing invalid bytes would change the record
// (invariant 6).
func (s *Splunk) Encode(rec opencdc.Record) ([]byte, error) {
	if rec.Payload.After == nil || len(rec.Payload.After.Bytes()) == 0 {
		return nil, errf(CodeRecordUnsupported, "preset", "drop deletes upstream (for example with the filter processor)",
			"record (operation %q) has no payload.after, and a HEC event needs one", rec.Operation)
	}
	p := rec.Payload.After.Bytes()
	var ev json.RawMessage
	switch {
	case json.Valid(p):
		ev = p
	case utf8.Valid(p):
		s, err := marshal(string(p))
		if err != nil {
			return nil, errf(CodeRecordUnsupported, "preset", "", "encoding the payload as a JSON string: %v", err)
		}
		ev = s
	default:
		return nil, errf(CodeRecordUnsupported, "preset", "encode the payload as JSON or UTF-8 text upstream",
			"payload.after is neither JSON nor UTF-8 text, and HEC cannot carry it unchanged")
	}
	out, err := marshal(hecEvent{Event: ev, Index: s.cfg.Index, Source: s.cfg.Source, Sourcetype: s.cfg.Sourcetype, Host: s.cfg.Host})
	if err != nil {
		return nil, errf(CodeRecordUnsupported, "preset", "", "encoding the HEC event: %v", err)
	}
	return out, nil
}

// marshal encodes v as compact JSON on one line without escaping <, > and &,
// so the event reaches Splunk as the record carried it.
func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// Body joins events with newlines, which HEC accepts between JSON objects.
func (s *Splunk) Body(events [][]byte) []byte {
	return bytes.Join(events, []byte{'\n'})
}

func (s *Splunk) header(req *http.Request) {
	req.Header.Set("Authorization", "Splunk "+s.cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	// The channel is required for indexer acknowledgment and ignored
	// otherwise, so it is always sent.
	req.Header.Set("X-Splunk-Request-Channel", s.Channel())
}

func (s *Splunk) NewRequest(ctx context.Context, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.eventURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("creating HEC request: %w", err)
	}
	s.header(req)
	return req, nil
}

// hecResponse is HEC's answer to an event or ack request.
type hecResponse struct {
	Text               string          `json:"text"`
	Code               *int            `json:"code"`
	AckID              *uint64         `json:"ackId"`
	InvalidEventNumber *int            `json:"invalid-event-number"`
	Acks               map[string]bool `json:"acks"`
}

// Classify reads HEC's response to a request of n events. It classifies by
// the HEC code, not only the status:
//
//   - 2xx with code 0: accepted (with the ack id, if any).
//   - 429, 5xx, or a transient code: retry the request.
//   - an event-data code with invalid-event-number N: event N refused.
//   - a configuration code: stop.
//   - anything else, including a body that is not a HEC response:
//     unattributable.
func (s *Splunk) Classify(status int, body []byte, n int) Verdict {
	var r hecResponse
	if err := json.Unmarshal(body, &r); err != nil || r.Code == nil {
		if status == http.StatusTooManyRequests || status >= 500 {
			return Verdict{Kind: KindRetry, Reason: fmt.Sprintf("status %d", status)}
		}
		return Verdict{Kind: KindUnattributable, Reason: fmt.Sprintf("status %d with a body that is not a HEC response", status)}
	}
	code := *r.Code
	v := Verdict{VendorCode: strconv.Itoa(code), Reason: r.Text}
	if r.AckID != nil {
		v.Ticket, v.HasTicket = strconv.FormatUint(*r.AckID, 10), true
	}
	if status/100 == 2 && code == 0 {
		v.Kind = KindAccepted
		return v
	}
	if splunkRetryCodes[code] || status == http.StatusTooManyRequests || status >= 500 {
		v.Kind = KindRetry
		return v
	}
	if r.InvalidEventNumber != nil {
		// invalid-event-number is trusted only for the event-data codes,
		// where 10.6.2.5 reports it 0-based. For code 7 (incorrect index) it
		// reports the same event 1-based: trusting that number would count
		// the refused event as written.
		// guard: splunk-event-number-codes tests=^TestSplunkClassify|^TestWriter_IncorrectIndexStops$ pkgs=./internal/preset
		if !splunkEventCodes[code] {
			v.Kind = KindUnattributable
			if splunkConfigCodes[code] {
				v.Kind = KindConfigRejected
			}
			return v
		}
		v.Kind, v.FailedIndex = KindRecordRejected, *r.InvalidEventNumber
		return v
	}
	if splunkConfigCodes[code] {
		v.Kind = KindConfigRejected
		return v
	}
	v.Kind = KindUnattributable
	return v
}

// Poll asks HEC which ack ids of this channel are true. An id HEC reports true
// once is released, and later polls (and unknown ids) answer false, so a lost
// poll response ends in a resend, never in a record counted twice or skipped.
func (s *Splunk) Poll(ctx context.Context, c *http.Client, tickets []string) (map[string]bool, error) {
	ids := make([]uint64, 0, len(tickets))
	for _, t := range tickets {
		id, err := strconv.ParseUint(t, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("ack id %q is not a number", t)
		}
		ids = append(ids, id)
	}
	body, _ := json.Marshal(map[string][]uint64{"acks": ids})
	status, r, err := s.call(ctx, c, http.MethodPost, s.ackURL, body)
	if err != nil {
		return nil, err
	}
	if status == http.StatusOK && r.Acks != nil {
		return r.Acks, nil
	}
	if r.Code != nil && splunkConfigCodes[*r.Code] {
		return nil, errf(CodeConfigRejected, "auth.token", ackFix,
			"HEC refused the acknowledgment poll with %d (code %d: %s)", status, *r.Code, r.Text)
	}
	return nil, fmt.Errorf("HEC answered the acknowledgment poll with %d", status)
}

const ackFix = "enable indexer acknowledgment (useACK) on the HEC token, or set splunk.ack to accepted " +
	"to accept that a 200 only means HEC queued the data"

// Check verifies HEC is healthy and, in indexer mode, that the token has
// indexer acknowledgment enabled, by polling an id on a fresh channel (HEC
// answers 400 code 14 when it is disabled). It sends no events.
func (s *Splunk) Check(ctx context.Context, c *http.Client) error {
	status, r, err := s.call(ctx, c, http.MethodGet, s.healthURL, nil)
	if err != nil {
		return fmt.Errorf("checking HEC health at %s: %w", s.healthURL, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("HEC health check answered %d (%s); check url and that HEC is enabled", status, r.Text)
	}
	if s.AckClass() != AckAsync {
		return nil
	}
	status, r, err = s.call(ctx, c, http.MethodPost, s.ackURL, []byte(`{"acks":[0]}`))
	if err != nil {
		return fmt.Errorf("checking HEC indexer acknowledgment: %w", err)
	}
	if status == http.StatusOK {
		return nil
	}
	code := -1
	if r.Code != nil {
		code = *r.Code
	}
	if status/100 == 4 {
		return errf(CodeConfigRejected, "auth.token", ackFix,
			"HEC refused an acknowledgment poll with %d (code %d: %s)", status, code, r.Text)
	}
	return fmt.Errorf("HEC answered the acknowledgment check with %d (code %d: %s)", status, code, r.Text)
}

func (s *Splunk) call(ctx context.Context, c *http.Client, method, url string, body []byte) (int, hecResponse, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return 0, hecResponse{}, err
	}
	s.header(req)
	resp, err := c.Do(req)
	if err != nil {
		return 0, hecResponse{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	if err != nil {
		return 0, hecResponse{}, err
	}
	var r hecResponse
	_ = json.Unmarshal(b, &r) // a non-HEC body leaves r empty; callers use the status
	return resp.StatusCode, r, nil
}

// newGUID returns a random (version 4) GUID for the HEC channel.
func newGUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
