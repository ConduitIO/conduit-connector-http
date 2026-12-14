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
	"context"
	"fmt"
	"net/http"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Stable error codes of presets. Codes are API: never renamed or reused.
const (
	// CodeConfigRejected: the receiver refused the request or the
	// configuration (a bad token, a wrong index, acknowledgment disabled).
	// Every record of the request is equally affected, so the destination
	// stops instead of sending records to the DLQ one at a time.
	CodeConfigRejected = "http.preset.config_rejected"
	// CodeResponseUnattributable: the response does not say which records it
	// is about. No record of the request is reported written.
	CodeResponseUnattributable = "http.preset.response_unattributable"
	// CodeRecordRejected: the receiver refused one record's data. That record
	// fails (the pipeline's DLQ policy applies); the records before it are
	// written only when the preset's ack condition holds for them.
	CodeRecordRejected = "http.preset.record_rejected"
	// CodeRecordUnsupported: the record cannot be encoded for the receiver
	// (no payload, or bytes the receiver cannot carry unchanged).
	CodeRecordUnsupported = "http.preset.record_unsupported"
	// CodeAckTimeout: the receiver never confirmed a request within the ack
	// timeout, after every resend.
	CodeAckTimeout = "http.preset.ack_timeout"
	// CodeRetriesExhausted: transient failures outlasted maxRetries or retryBudget.
	CodeRetriesExhausted = "http.preset.retries_exhausted"
	// CodeUnknown: the preset name is not known.
	CodeUnknown = "http.preset.unknown"
)

// AckClass is what a preset's success response means (design 2a, "The ack
// rule for presets"). The destination acks a record only when its preset's
// condition holds.
type AckClass string

const (
	// AckDurable: the success response says the receiver stored the data.
	AckDurable AckClass = "durable"
	// AckAsync: a success response only queues the data; a second call
	// confirms it (Splunk indexer acknowledgment). Records are written only
	// when that call returns true.
	AckAsync AckClass = "acknowledged-async"
	// AckAccepted: the success response means queued, with no durability
	// statement. A preset opens in this class only when the operator named
	// it (`<preset>.ack: accepted`, decision D3).
	AckAccepted AckClass = "accepted"
)

// Limits bound one request.
type Limits struct {
	// MaxRecords is the most events in one request.
	MaxRecords int
	// MaxBytes is the most body bytes in one request. One event larger than
	// this is sent alone.
	MaxBytes int
}

// Kind is the class of a response.
type Kind int

const (
	// KindAccepted: the receiver took every event of the request. Ticket
	// holds the ack id when the class is AckAsync.
	KindAccepted Kind = iota
	// KindRetry: transient. The whole request may be sent again.
	KindRetry
	// KindRecordRejected: the event at FailedIndex was refused for its data.
	// Events before it may have been taken (see Ticket); events after it
	// were not.
	KindRecordRejected
	// KindConfigRejected: the request or the configuration was refused.
	KindConfigRejected
	// KindUnattributable: the response cannot be attributed to records.
	KindUnattributable
)

func (k Kind) String() string {
	switch k {
	case KindAccepted:
		return "accepted"
	case KindRetry:
		return "retry"
	case KindRecordRejected:
		return "record-rejected"
	case KindConfigRejected:
		return "config-rejected"
	case KindUnattributable:
		return "unattributable"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

// Verdict is a preset's reading of one response.
type Verdict struct {
	Kind Kind
	// FailedIndex is the 0-based index of the refused event within the
	// request (KindRecordRejected only).
	FailedIndex int
	// Ticket is the receiver's handle for confirming the request later
	// (Splunk's ackId); HasTicket says whether the response carried one.
	Ticket    string
	HasTicket bool
	// VendorCode and Reason are the receiver's own code and text, for errors.
	VendorCode string
	Reason     string
}

// Preset is a named profile of the HTTP destination for one receiver. It fixes
// the request shape, the batch limits, the auth, how a response is classified
// (including partial failure inside a 2xx or a 4xx) and what a success means.
// The seam exists for the presets listed in the security data connectors
// design (2a); splunk-hec is the first.
type Preset interface {
	// Name is the preset's configuration name.
	Name() string
	// AckClass is what a success response means for this configuration.
	AckClass() AckClass
	// Limits bound one request.
	Limits() Limits
	// Encode turns one record into one event of a request body. An error
	// carries CodeRecordUnsupported and fails that record without sending it.
	Encode(rec opencdc.Record) ([]byte, error)
	// Body joins encoded events into one request body.
	Body(events [][]byte) []byte
	// NewRequest builds the request for a body, auth included.
	NewRequest(ctx context.Context, body []byte) (*http.Request, error)
	// Classify reads a response to a request of n events. It must never
	// return KindAccepted for a response that does not cover all n events.
	Classify(status int, body []byte, n int) Verdict
	// Poll asks which tickets are confirmed. A ticket missing from the
	// result is not confirmed. An *httpcore.Error with CodeConfigRejected
	// stops the destination; any other error means "unknown, ask again".
	Poll(ctx context.Context, c *http.Client, tickets []string) (map[string]bool, error)
	// NewSession discards every ticket issued so far and starts a new
	// confirmation session (Splunk: a new channel GUID). Tickets of the old
	// session are never polled again.
	NewSession()
	// Check verifies at Open that the receiver is reachable and, where the
	// class needs it, that confirmation is enabled. It sends no records.
	Check(ctx context.Context, c *http.Client) error
}

func errf(code, path, fix, format string, args ...any) *httpcore.Error {
	return &httpcore.Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}
