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
	Requests, Resends, AckTimeouts, PartialFailures, SessionResets int64
}

// maxTicketsPerSession bounds the tickets a confirmation session remembers;
// past it the writer starts a new session between two Writes.
const maxTicketsPerSession = 10000

// maxRejectionsPerWrite bounds how many refused records one Write handles by
// sending the records after them again. Past it the remaining records are not
// sent again in this Write (they are nacked, as they would be anyway).
const maxRejectionsPerWrite = 16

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
	stats struct {
		requests, resends, ackTimeouts, partialFailures, sessionResets atomic.Int64
	}

	// seen holds every ticket issued in the current confirmation session.
	// The receiver issues a ticket once per session (Splunk: ack ids grow
	// per channel), so a ticket seen twice means its counter was reset (a
	// restart) or requests reached different nodes, and no ticket of the
	// session can be trusted.
	seen map[string]struct{}

	// State of the Write in progress.
	events     [][]byte
	chunks     []*chunk
	rejections int
}

// NewWriter returns a Writer.
func NewWriter(cfg WriterConfig) *Writer {
	w := &Writer{cfg: cfg, p: cfg.Preset, class: cfg.Preset.AckClass(), sleep: cfg.Sleep, now: cfg.Now,
		seen: map[string]struct{}{}}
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
	return Stats{w.stats.requests.Load(), w.stats.resends.Load(), w.stats.ackTimeouts.Load(),
		w.stats.partialFailures.Load(), w.stats.sessionResets.Load()}
}

// chunk is one request's worth of consecutive events of a Write.
type chunk struct {
	start, end int // event indexes of this Write, end exclusive
	// sent: submitted at least once.
	sent bool
	// done: the preset's ack condition holds for every event of the chunk.
	done bool
	// rejected: the receiver refused the single event of this chunk for its
	// data. err holds the refusal. The chunks after it are still sent.
	rejected bool
	// err: the chunk failed. Unless rejected, nothing after it is sent.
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
// are sent again (at-least-once, may duplicate). The events after N are sent
// again and confirmed by the same rule before Write returns (N, err), so the
// receiver has them although the SDK nacks them: a redelivery or a DLQ copy
// of them is a duplicate, never the only copy.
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
	if len(w.seen) > maxTicketsPerSession {
		// Nothing is waiting between two Writes, so no ticket is lost.
		w.p.NewSession()
		w.seen = map[string]struct{}{}
	}
	w.events, w.chunks, w.rejections = events, w.split(events), 0
	defer func() { w.events, w.chunks = nil, nil }()

	w.run(ctx)

	n := 0
	for i, c := range w.chunks {
		// Invariant 1: the written prefix ends at the first chunk whose ack
		// condition does not hold, whatever the chunks after it did.
		// guard: preset-written-only-when-confirmed tests=^TestWriter_ pkgs=./internal/preset
		if !c.done {
			if c.rejected {
				return n, w.rejectedErr(i)
			}
			return n, c.failure(ctx)
		}
		n = c.end
	}
	return n, nil
}

// rejectedErr is the error of the refused chunk at i, stating how many of the
// records after it are confirmed (and so will be duplicates when redelivered
// or sent to the DLQ). It counts only confirmed chunks.
func (w *Writer) rejectedErr(i int) error {
	c := w.chunks[i]
	after, confirmed := len(w.events)-c.end, 0
	for _, x := range w.chunks[i+1:] {
		if x.done {
			confirmed += x.end - x.start
		}
	}
	var herr *httpcore.Error
	if !errors.As(c.err, &herr) || after == 0 {
		return c.err
	}
	out := *herr
	out.Msg += fmt.Sprintf("; %d of the %d records after it in this batch were sent again and confirmed "+
		"(the receiver has those, so a redelivery or DLQ copy of them is a duplicate)", confirmed, after)
	return &out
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

// open returns the chunks still in play: not done, not refused, and before the
// first chunk that failed for good. Nothing after such a failure is sent.
func (w *Writer) open() []*chunk {
	var out []*chunk
	for _, c := range w.chunks {
		if c.err != nil && !c.rejected {
			break
		}
		if !c.done && !c.rejected {
			out = append(out, c)
		}
	}
	return out
}

// insertAfter puts chunks right after c in the Write's chunk list.
func (w *Writer) insertAfter(c *chunk, add ...*chunk) {
	for i, x := range w.chunks {
		if x == c {
			out := make([]*chunk, 0, len(w.chunks)+len(add))
			out = append(out, w.chunks[:i+1]...)
			out = append(out, add...)
			w.chunks = append(out, w.chunks[i+1:]...)
			return
		}
	}
}

// run sends, polls and sends again until every chunk in play is done or failed.
func (w *Writer) run(ctx context.Context) {
	interval := min(50*time.Millisecond, w.cfg.PollInterval)
	for {
		w.sendDue(ctx)
		w.pollWaiting(ctx)
		if len(w.open()) == 0 {
			return
		}
		if err := w.sleep(ctx, interval); err != nil {
			for _, c := range w.open() {
				c.err = fmt.Errorf("waiting for confirmation: %w", err)
			}
			return
		}
		interval = min(interval*2, w.cfg.PollInterval)
	}
}

// sendDue sends every chunk in play that was never sent, must be sent again,
// or whose confirmation timed out (within MaxResends), until none is due.
// Fresh chunks go out in order without waiting for confirmations, so those
// overlap.
func (w *Writer) sendDue(ctx context.Context) {
	for {
		c, timedOut := w.nextDue()
		if c == nil {
			return
		}
		if c.sent {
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
				c.waiting, c.resend = false, false
				c.err = errf(CodeAckTimeout, "maxRetries",
					"check the receiver's acknowledgment health, or raise the ack timeout or maxRetries",
					"%d records were not confirmed after %d resends", c.end-c.start, c.resends)
				continue
			}
			c.resends++
			w.stats.resends.Add(1)
		}
		w.submit(ctx, c)
	}
}

func (w *Writer) nextDue() (*chunk, bool) {
	now := w.now()
	for _, c := range w.open() {
		timedOut := c.waiting && !now.Before(c.deadline)
		if !c.sent || c.resend || timedOut {
			return c, timedOut
		}
	}
	return nil, false
}

// pollWaiting asks the receiver about every waiting chunk at once. A failed
// poll is "unknown": the chunks keep waiting until their deadline, never
// counted as confirmed.
func (w *Writer) pollWaiting(ctx context.Context) {
	var waiting []*chunk
	var tickets []string
	for _, c := range w.open() {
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

// resetSession discards every ticket issued so far: the preset starts a new
// session (Splunk: a new channel) and every waiting chunk is sent again.
// Their data may or may not be stored; a resend can only duplicate it.
func (w *Writer) resetSession(ctx context.Context, reason string) {
	w.stats.sessionResets.Add(1)
	w.p.NewSession()
	w.seen = map[string]struct{}{}
	n := 0
	for _, c := range w.chunks {
		if c.waiting {
			c.waiting, c.resend, c.ticket = false, true, ""
			n++
		}
	}
	sdk.Logger(ctx).Warn().Str("preset", w.p.Name()).Int("requests_resent", n).Str("reason", reason).
		Msg("confirmation tickets can no longer be trusted, starting a new session and sending the waiting records again (may duplicate)")
}

// wait makes c wait for ticket, unless the ticket was issued before in this
// session.
func (w *Writer) wait(ctx context.Context, c *chunk, ticket string) {
	// Invariant 1: a ticket issued twice in one session names two requests,
	// and its "true" cannot say which one was stored (Splunk resets its ack
	// ids on a restart; nodes behind a load balancer count separately).
	// Confirming both on one "true" could count records that were never
	// stored. Discard every ticket and send the waiting records again.
	// guard: preset-ticket-issued-once tests=^TestWriter_RepeatedTicket pkgs=./internal/preset
	if w.ticketSeen(ticket) {
		w.resetSession(ctx, "the receiver issued ticket "+ticket+" twice")
		c.resend = true
		return
	}
	w.seen[ticket] = struct{}{}
	c.waiting, c.ticket, c.deadline = true, ticket, w.now().Add(w.cfg.AckTimeout)
}

func (w *Writer) ticketSeen(ticket string) bool {
	_, ok := w.seen[ticket]
	return ok
}

// submit sends one chunk and records what the response means in its state.
// On a partial failure at event N it shortens c to the events before N, and
// inserts after it the refused event N and, as a fresh chunk to send, the
// events after N.
func (w *Writer) submit(ctx context.Context, c *chunk) {
	c.sent, c.waiting, c.resend, c.ticket = true, false, false, ""
	n := c.end - c.start
	v, err := w.send(ctx, w.p.Body(w.events[c.start:c.end]), n)
	if err != nil {
		c.err = err
		return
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
				return
			}
			w.wait(ctx, c, v.Ticket)
		}
	case KindRecordRejected:
		w.rejected(ctx, c, v)
	case KindConfigRejected:
		c.err = errf(CodeConfigRejected, "", "fix the receiver or the connector configuration named in the reason",
			"the receiver refused the request (vendor code %s: %s)", v.VendorCode, v.Reason)
	default:
		c.err = errf(CodeResponseUnattributable, "", "check the url points at the receiver's endpoint",
			"the response cannot be attributed to records (vendor code %s: %s)", v.VendorCode, v.Reason)
	}
}

// rejected handles a refusal of event v.FailedIndex of chunk c.
func (w *Writer) rejected(ctx context.Context, c *chunk, v Verdict) {
	w.stats.partialFailures.Add(1)
	n := c.end - c.start
	// guard: preset-failed-index-in-range tests=^TestWriter_FailedIndexOutOfRangeIsUnattributable$ pkgs=./internal/preset
	if v.FailedIndex < 0 || v.FailedIndex >= n {
		c.err = errf(CodeResponseUnattributable, "", "report the response to the connector maintainers",
			"the receiver named event %d of a request of %d (vendor code %s: %s)", v.FailedIndex, n, v.VendorCode, v.Reason)
		return
	}
	failed, end := c.start+v.FailedIndex, c.end
	refusal := errf(CodeRecordRejected, "", "fix the record and replay it from the DLQ",
		"the receiver refused record %d of the batch for its data (vendor code %s: %s)", failed, v.VendorCode, v.Reason)
	w.rejections++

	var add []*chunk
	if v.FailedIndex == 0 {
		// c becomes the refused event itself.
		c.end, c.rejected, c.err = failed+1, true, refusal
	} else {
		c.end = failed
		add = append(add, &chunk{start: failed, end: failed + 1, sent: true, rejected: true, err: refusal})
		if w.class == AckAsync && v.HasTicket {
			w.wait(ctx, c, v.Ticket)
		} else {
			// No ticket: the events before the refused one cannot be
			// confirmed, so they are sent again.
			c.resend = true
		}
	}
	// The events after the refused one were not taken. They are sent again
	// as their own request and confirmed by the same rule, so the receiver
	// has them before Write returns, although the SDK nacks them with the
	// refused record. Bounded per Write, so many refused records cannot
	// cause unbounded resends; past the bound they are only nacked.
	// guard: preset-resend-after-rejected tests=^TestWriter_RecordsAfterTheRejectedOneAreSentAndConfirmed$ pkgs=./internal/preset
	if failed+1 < end {
		rest := &chunk{start: failed + 1, end: end}
		if w.rejections > maxRejectionsPerWrite {
			rest.sent, rest.err = true, fmt.Errorf("not sent again: more than %d records of this batch were refused", maxRejectionsPerWrite)
		}
		add = append(add, rest)
	}
	w.insertAfter(c, add...)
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
			// The receiver may have restarted or the request may have
			// reached it with no answer: its ticket, or a reset of its
			// ticket counter, would go unseen, so a later "true" for a
			// waiting ticket could be about this request's data.
			// guard: preset-reset-on-transport-error tests=^TestWriter_TransportErrorDiscardsWaitingTickets$ pkgs=./internal/preset
			w.resetSession(ctx, "transport error: "+err.Error())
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
