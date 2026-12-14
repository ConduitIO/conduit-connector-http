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
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// maxResponseBody bounds how much of a response is read for classification.
const maxResponseBody = 64 << 10

// WriterConfig configures a Writer.
type WriterConfig struct {
	Preset Preset
	Client *http.Client
	Retry  httpcore.RetryPolicy
	// AckTimeout is how long an AckAsync request may wait for confirmation
	// before it is sent again.
	AckTimeout time.Duration
	// PollInterval is the longest wait between two confirmation polls. Polls
	// start fast and back off to it.
	PollInterval time.Duration
	// MaxResends bounds how often one request is sent again after its
	// confirmation timed out or could not be obtained.
	MaxResends int
	// OnAckTimeout is called for every confirmation that timed out.
	OnAckTimeout func()

	// Sleep and Now are replaced in tests.
	Sleep func(ctx context.Context, d time.Duration) error
	Now   func() time.Time
}

// Stats counts what a Writer did.
type Stats struct {
	Requests, Resends, AckTimeouts, PartialFailures int64
}

// Writer writes records through a preset. It applies the preset's ack rule:
// Write reports a record written only when the preset's condition holds for
// the request that carried it. It is not safe for concurrent Write calls,
// which the SDK never makes.
type Writer struct {
	cfg   WriterConfig
	p     Preset
	class AckClass
	sleep func(ctx context.Context, d time.Duration) error
	now   func() time.Time
	stats struct{ requests, resends, ackTimeouts, partialFailures atomic.Int64 }
}

// NewWriter returns a Writer.
func NewWriter(cfg WriterConfig) *Writer {
	w := &Writer{cfg: cfg, p: cfg.Preset, class: cfg.Preset.AckClass(), sleep: cfg.Sleep, now: cfg.Now}
	if w.sleep == nil {
		w.sleep = sleepCtx
	}
	if w.now == nil {
		w.now = time.Now
	}
	return w
}

// Stats returns a snapshot of the counters.
func (w *Writer) Stats() Stats {
	return Stats{w.stats.requests.Load(), w.stats.resends.Load(), w.stats.ackTimeouts.Load(), w.stats.partialFailures.Load()}
}

// chunk is one request's worth of consecutive events of a Write.
type chunk struct {
	start, end int // event indexes of this Write, end exclusive
	// done: the preset's ack condition holds for every event of the chunk.
	done bool
	// err: the chunk failed for good; it is the error reported for the
	// record at start.
	err error
	// waiting: sent, accepted, waiting for ticket to be confirmed.
	waiting  bool
	ticket   string
	deadline time.Time
	// resend: must be sent again (its events may or may not be stored).
	resend  bool
	resends int
}

// Write writes records and returns how many leading records are written, with
// the error for the first one that is not (the SDK's prefix contract: records
// from n on are nacked with err).
//
// Invariant 1: a record is counted only when the preset's ack condition holds
// for the request that carried it: a success response for AckDurable and
// AckAccepted, a confirmed ticket for AckAsync. A partial failure at event N
// counts the events before N only through a confirmed ticket; without one they
// are sent again (at-least-once, may duplicate).
func (w *Writer) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	events := make([][]byte, 0, len(records))
	var encErr error
	for i, rec := range records {
		ev, err := w.p.Encode(rec)
		if err != nil {
			encErr = fmt.Errorf("record %d of the batch: %w", i, err)
			break
		}
		events = append(events, ev)
	}
	n, err := w.deliver(ctx, events)
	if err != nil {
		return n, err
	}
	if encErr != nil {
		return len(events), encErr
	}
	return len(records), nil
}

// split cuts events into chunks within the preset's limits.
func (w *Writer) split(events [][]byte) []*chunk {
	lim := w.p.Limits()
	var out []*chunk
	start, size := 0, 0
	for i, ev := range events {
		if i > start && (i-start >= lim.MaxRecords || size+len(ev)+1 > lim.MaxBytes) {
			out = append(out, &chunk{start: start, end: i})
			start, size = i, 0
		}
		size += len(ev) + 1
	}
	if start < len(events) {
		out = append(out, &chunk{start: start, end: len(events)})
	}
	return out
}

// deliver sends events and returns how many leading ones are written.
func (w *Writer) deliver(ctx context.Context, events [][]byte) (int, error) {
	chunks := w.split(events)

	// Send every chunk, so confirmations overlap. The first failure stops
	// sending: nothing after it can be reported written.
	for i := 0; i < len(chunks); i++ {
		if tail := w.submit(ctx, events, chunks[i]); tail != nil || chunks[i].err != nil {
			chunks = chunks[:i+1]
			if tail != nil {
				chunks = append(chunks, tail)
			}
			break
		}
	}

	w.await(ctx, events, &chunks)

	n := 0
	for _, c := range chunks {
		// Invariant 1: the written prefix ends at the first chunk whose ack
		// condition does not hold, whatever the chunks after it did.
		// guard: preset-written-only-when-confirmed tests=^TestWriter_ pkgs=./internal/preset
		if !c.done {
			return n, c.failure(ctx)
		}
		n = c.end
	}
	return n, nil
}

func (c *chunk) failure(ctx context.Context) error {
	if c.err != nil {
		return c.err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("waiting for confirmation: %w", err)
	}
	return errors.New("records were not confirmed (this is a bug in the preset writer)")
}

// outstanding returns the chunks before the first failed one that are not
// done yet. Chunks after a failure cannot change the written prefix.
func outstanding(chunks []*chunk) []*chunk {
	var out []*chunk
	for _, c := range chunks {
		if c.err != nil {
			break
		}
		if !c.done {
			out = append(out, c)
		}
	}
	return out
}

// await polls confirmations, and sends again what timed out or could not be
// confirmed, until every chunk before the first failure is done or failed.
func (w *Writer) await(ctx context.Context, events [][]byte, chunks *[]*chunk) {
	interval := min(50*time.Millisecond, w.cfg.PollInterval)
	for len(outstanding(*chunks)) > 0 {
		w.resendDue(ctx, events, chunks)
		w.pollWaiting(ctx, outstanding(*chunks))
		if len(outstanding(*chunks)) == 0 {
			return
		}
		if err := w.sleep(ctx, interval); err != nil {
			for _, c := range outstanding(*chunks) {
				c.err = fmt.Errorf("waiting for confirmation: %w", err)
			}
			return
		}
		interval = min(interval*2, w.cfg.PollInterval)
	}
}

// resendDue sends again every outstanding chunk that must be resent or whose
// confirmation timed out, within MaxResends.
func (w *Writer) resendDue(ctx context.Context, events [][]byte, chunks *[]*chunk) {
	now := w.now()
	for _, c := range outstanding(*chunks) {
		timedOut := c.waiting && !now.Before(c.deadline)
		if !c.resend && !timedOut {
			continue
		}
		if timedOut {
			w.stats.ackTimeouts.Add(1)
			if w.cfg.OnAckTimeout != nil {
				w.cfg.OnAckTimeout()
			}
			sdk.Logger(ctx).Warn().Str("preset", w.p.Name()).Str("ticket", c.ticket).
				Int("records", c.end-c.start).Dur("ack_timeout", w.cfg.AckTimeout).
				Msg("no confirmation within the ack timeout, sending the records again (may duplicate)")
		}
		if c.resends >= w.cfg.MaxResends {
			c.err = errf(CodeAckTimeout, "maxRetries",
				"check the receiver's acknowledgment health, or raise the ack timeout or maxRetries",
				"%d records were not confirmed after %d resends", c.end-c.start, c.resends)
			return
		}
		c.resends++
		w.stats.resends.Add(1)
		if tail := w.submit(ctx, events, c); tail != nil || c.err != nil {
			w.cut(chunks, c, tail)
			return // the chunk list changed
		}
	}
}

// pollWaiting asks the receiver about every waiting chunk at once. A failed
// poll is "unknown": the chunks keep waiting until their deadline, never
// counted as confirmed.
func (w *Writer) pollWaiting(ctx context.Context, open []*chunk) {
	var waiting []*chunk
	var tickets []string
	for _, c := range open {
		if c.waiting {
			waiting = append(waiting, c)
			tickets = append(tickets, c.ticket)
		}
	}
	if len(waiting) == 0 {
		return
	}
	acks, err := w.p.Poll(ctx, w.cfg.Client, tickets)
	var herr *httpcore.Error
	switch {
	case errors.As(err, &herr) && herr.Code == CodeConfigRejected:
		waiting[0].err = err
	case err != nil:
		sdk.Logger(ctx).Debug().Err(err).Str("preset", w.p.Name()).Msg("confirmation poll failed, will poll again")
	default:
		for _, c := range waiting {
			if acks[c.ticket] {
				c.waiting, c.done = false, true
			}
		}
	}
}

// cut drops every chunk after c and appends tail, after c failed or split on a
// resend.
func (w *Writer) cut(chunks *[]*chunk, c *chunk, tail *chunk) {
	for i, x := range *chunks {
		if x == c {
			*chunks = (*chunks)[:i+1]
			if tail != nil {
				*chunks = append(*chunks, tail)
			}
			return
		}
	}
}

// submit sends one chunk and records what the response means in its state.
// On a partial failure it shortens c to the events before the failed one and
// returns the failed remainder as a new, failed chunk.
func (w *Writer) submit(ctx context.Context, events [][]byte, c *chunk) *chunk {
	c.waiting, c.resend, c.ticket = false, false, ""
	n := c.end - c.start
	v, err := w.send(ctx, w.p.Body(events[c.start:c.end]), n)
	if err != nil {
		c.err = err
		return nil
	}
	switch v.Kind {
	case KindAccepted:
		c.done = true
		// Invariant 1: for AckAsync a success response only queues the
		// events; they are written when the ticket is confirmed.
		// guard: preset-async-waits-for-confirmation tests=^TestWriter_AsyncIsNotWrittenBeforeConfirmation$ pkgs=./internal/preset
		if w.class == AckAsync {
			c.done = false
			// guard: preset-async-needs-ticket tests=^TestWriter_AsyncWithoutTicketStops$ pkgs=./internal/preset
			if !v.HasTicket {
				c.err = errf(CodeConfigRejected, w.p.Name()+".ack",
					"enable indexer acknowledgment on the token, or name the accepted ack mode to accept that success only means queued",
					"the receiver answered success without an ack id, so the records cannot be confirmed")
				return nil
			}
			c.waiting, c.ticket, c.deadline = true, v.Ticket, w.now().Add(w.cfg.AckTimeout)
		}
		return nil
	case KindRecordRejected:
		w.stats.partialFailures.Add(1)
		// guard: preset-failed-index-in-range tests=^TestWriter_FailedIndexOutOfRangeIsUnattributable$ pkgs=./internal/preset
		if v.FailedIndex < 0 || v.FailedIndex >= n {
			c.err = errf(CodeResponseUnattributable, "", "report the response to the connector maintainers",
				"the receiver named event %d of a request of %d (vendor code %s: %s)", v.FailedIndex, n, v.VendorCode, v.Reason)
			return nil
		}
		failed := c.start + v.FailedIndex
		tail := &chunk{start: failed, end: c.end, err: errf(CodeRecordRejected, "",
			"fix the record; the records after it in this batch were not written and are nacked with it",
			"the receiver refused record %d of the batch for its data (vendor code %s: %s)", failed, v.VendorCode, v.Reason)}
		if v.FailedIndex == 0 {
			c.end, c.err = tail.end, tail.err
			return nil
		}
		c.end = failed
		if w.class == AckAsync && v.HasTicket {
			c.waiting, c.ticket, c.deadline = true, v.Ticket, w.now().Add(w.cfg.AckTimeout)
		} else {
			// No ticket: the events before the failed one cannot be
			// confirmed, so they are sent again.
			c.resend = true
		}
		return tail
	case KindConfigRejected:
		c.err = errf(CodeConfigRejected, "", "fix the receiver or the connector configuration named in the reason",
			"the receiver refused the request (vendor code %s: %s)", v.VendorCode, v.Reason)
		return nil
	default:
		c.err = errf(CodeResponseUnattributable, "", "check the url points at the receiver's endpoint",
			"the response cannot be attributed to records (vendor code %s: %s)", v.VendorCode, v.Reason)
		return nil
	}
}

// send performs one request with transient retries and returns the verdict of
// the last response. A transport error is retried whether or not the request
// was sent: a resend can only duplicate events (at-least-once), never lose one.
func (w *Writer) send(ctx context.Context, body []byte, n int) (Verdict, error) {
	start := w.now()
	for attempt := 0; ; attempt++ {
		w.stats.requests.Add(1)
		status, header, respBody, err := w.do(ctx, body)
		var lastErr error
		var retryAfter time.Duration
		var hasRetryAfter bool
		if err != nil {
			if ctx.Err() != nil {
				return Verdict{}, fmt.Errorf("sending request: %w", ctx.Err())
			}
			lastErr = err
		} else {
			v := w.p.Classify(status, respBody, n)
			if v.Kind != KindRetry {
				return v, nil
			}
			lastErr = fmt.Errorf("receiver answered %d (vendor code %s: %s)", status, v.VendorCode, v.Reason)
			if ra := header.Get("Retry-After"); ra != "" {
				retryAfter, hasRetryAfter = httpcore.ParseRetryAfter(ra, w.now())
			}
		}
		wait, ok := w.cfg.Retry.Next(attempt, w.now().Sub(start), retryAfter, hasRetryAfter)
		if !ok {
			return Verdict{}, &httpcore.Error{Code: CodeRetriesExhausted, Path: "maxRetries",
				Msg: fmt.Sprintf("gave up after %d retries", attempt),
				Fix: "raise maxRetries or retryBudget, or fix the receiver", Err: lastErr}
		}
		if err := w.sleep(ctx, wait); err != nil {
			return Verdict{}, fmt.Errorf("waiting to retry: %w", err)
		}
	}
}

func (w *Writer) do(ctx context.Context, body []byte) (int, http.Header, []byte, error) {
	req, err := w.p.NewRequest(ctx, body)
	if err != nil {
		return 0, nil, nil, err
	}
	resp, err := w.cfg.Client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, err = io.Copy(&buf, io.LimitReader(resp.Body, maxResponseBody))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("reading response: %w", err)
	}
	return resp.StatusCode, resp.Header, buf.Bytes(), nil
}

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
