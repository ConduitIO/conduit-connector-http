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
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/rs/zerolog"
)

// Source is `mode: webhook`: an HTTP listener whose response to the
// sender is the acknowledgement of the record the request carried.
//
// The claim to check in review: no code path writes a 2xx status before Ack
// has been called for every record of that request, and every path that cannot
// get an ack answers non-2xx. The sender, not Conduit, is the replay buffer;
// the sender profile (webhook_config.go) refuses senders that cannot replay.
//
// Positions are synthetic: {v:1, epoch, seq} with a random per-process epoch.
// Nothing is persisted, because nothing was promised to the sender before the
// ack. A crash loses no 2xx-acknowledged record: the sender was told nothing,
// and retries.
type Source struct {
	cfg        Options
	profile    senderProfile
	ackTimeout time.Duration
	headerAuth httpcore.HeaderAuthenticator
	hmac       *httpcore.HMACVerifier
	ipLimit    *httpcore.IPLimiter
	method     string
	log        zerolog.Logger
	now        func() time.Time
	epoch      string

	srv *httpcore.Server

	mu             sync.Mutex
	seq            uint64
	queue          []queuedRecord
	notify         chan struct{}
	ledger         map[string]*entry // position -> entry
	inflight       map[string]*entry // idempotency key -> entry
	pendingRecords int
	pendingBytes   int64
	cache          *ackedCache
	torndown       bool

	draining  atomic.Bool
	drainOnce sync.Once
	graceDone chan struct{} // closed ShutdownGrace after the drain begins

	stats counters
}

type queuedRecord struct {
	rec opencdc.Record
	e   *entry
}

// New validates cfg and builds the source without binding a port.
func New(cfg Options) (*Source, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	profile, err := cfg.resolveProfile()
	if err != nil {
		return nil, err
	}
	hdrAuth, hm, err := cfg.buildAuth()
	if err != nil {
		return nil, err
	}
	var epoch [8]byte
	if _, err := rand.Read(epoch[:]); err != nil {
		return nil, fmt.Errorf("creating position epoch: %w", err)
	}
	return &Source{
		cfg:        cfg,
		profile:    profile,
		ackTimeout: cfg.ackTimeout(profile),
		headerAuth: hdrAuth,
		hmac:       hm,
		ipLimit:    httpcore.NewIPLimiter(cfg.MaxRequestsPerSecondPerIP, 10, 10000),
		method:     cfg.ListenMethod,
		log:        zerolog.Nop(),
		now:        time.Now,
		epoch:      hex.EncodeToString(epoch[:]),
		notify:     make(chan struct{}, 1),
		ledger:     map[string]*entry{},
		inflight:   map[string]*entry{},
		cache:      newAckedCache(cfg.DedupWindow, cfg.DedupMaxKeys),
		graceDone:  make(chan struct{}),
	}, nil
}

// Open binds the listener. ctx is cancelled when Conduit asks the source to
// stop; from then on new requests get 503 and requests in flight keep waiting
// for their acks until ShutdownGrace.
func (s *Source) Open(ctx context.Context) error {
	s.log = *sdk.Logger(ctx)
	srv, err := httpcore.NewServer(httpcore.ServerConfig{
		Addr: s.cfg.ListenAddr,
		TLS:  s.tlsConfig(),
		// The response is written after the ack wait, so the write deadline
		// must outlast it.
		WriteTimeout: s.ackTimeout + 5*time.Second,
	}, http.HandlerFunc(s.serve))
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}
	s.srv = srv
	context.AfterFunc(ctx, s.beginDrain)
	s.log.Info().Str("addr", srv.Addr().String()).Str("sender", s.profile.name).
		Dur("ackTimeout", s.ackTimeout).Msg("webhook source listening")
	return nil
}

func (s *Source) tlsConfig() *httpcore.TLSConfig {
	if s.cfg.TLSCertFile == "" {
		return nil
	}
	return &httpcore.TLSConfig{CertFile: s.cfg.TLSCertFile, KeyFile: s.cfg.TLSKeyFile, ClientCAFile: s.cfg.TLSClientCAFile}
}

// Addr returns the bound address, or "" before Open.
func (s *Source) Addr() string {
	if s.srv == nil {
		return ""
	}
	return s.srv.Addr().String()
}

// beginDrain stops admitting requests. Requests already waiting keep waiting
// for their acks for ShutdownGrace.
func (s *Source) beginDrain() {
	s.drainOnce.Do(func() {
		s.draining.Store(true)
		time.AfterFunc(s.cfg.ShutdownGrace, func() { close(s.graceDone) })
	})
}

// AckTimeout returns the effective ack timeout (configured or the profile's).
func (s *Source) AckTimeout() time.Duration { return s.ackTimeout }

// Pending returns the records and request body bytes currently in flight.
func (s *Source) Pending() (records int, bytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingRecords, s.pendingBytes
}

// LedgerSizes returns the number of positions and idempotency keys the ledger
// holds; both are zero once every request is acked or abandoned.
func (s *Source) LedgerSizes() (positions, keys int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ledger), len(s.inflight)
}

// SetClock replaces the clock used for signature recency and the dedup window.
// It is for tests.
func (s *Source) SetClock(now func() time.Time) {
	s.mu.Lock()
	s.now = now
	s.mu.Unlock()
}

// clock reads the time through the (replaceable) clock.
func (s *Source) clock() time.Time {
	s.mu.Lock()
	f := s.now
	s.mu.Unlock()
	return f()
}

// Stats returns the counters (answers by status and reason, coalesced and
// replayed requests).
func (s *Source) Stats() map[string]int64 { return s.stats.snapshot() }

// ---------------------------------------------------------------------------
// Request handling
// ---------------------------------------------------------------------------

// admit runs steps 1 to 3: admission, header authentication and capacity, none
// of which reads the body. It returns the bytes it reserved and whether the
// request may proceed; when it returns false the answer has been written.
func (s *Source) admit(w http.ResponseWriter, r *http.Request) (reserved int64, ok bool) {
	// 1. Admission, no body read.
	if r.URL.Path != s.cfg.ListenPath {
		s.rejectEarly(w, http.StatusNotFound, "not_found")
		return 0, false
	}
	if r.Method != s.method {
		w.Header().Set("Allow", s.method)
		s.rejectEarly(w, http.StatusMethodNotAllowed, "method")
		return 0, false
	}
	if httpcore.DeclaredTooLarge(r, s.cfg.MaxBodyBytes) {
		s.rejectEarly(w, http.StatusRequestEntityTooLarge, "too_large")
		return 0, false
	}

	// 2. Header-only authentication runs before capacity: an unauthenticated
	// caller can neither use capacity nor learn from a 429 or 503.
	if s.headerAuth != nil {
		// guard: webhook-header-auth-first tests=^TestWebhook_HeaderAuthBeforeCapacity$ pkgs=./
		if err := s.headerAuth.AuthenticateHeaders(r); err != nil {
			w.Header().Set("Connection", "close") // the body is not read
			s.authFailed(w, err)
			return 0, false
		}
	}
	if !s.ipLimit.Allow(r) {
		w.Header().Set("Retry-After", "1")
		s.rejectEarly(w, http.StatusTooManyRequests, "ip_limit")
		return 0, false
	}

	// 3. Capacity, no body read. Bytes are reserved before the read: the
	// declared length, or the worst case for a chunked request.
	if s.draining.Load() {
		s.retryAfter(w)
		s.rejectEarly(w, http.StatusServiceUnavailable, "draining")
		return 0, false
	}
	reserved = r.ContentLength
	if reserved < 0 {
		reserved = s.cfg.MaxBodyBytes
	}
	// guard: webhook-capacity-before-body tests=^TestWebhook_CapacityBeforeBody$ pkgs=./
	if !s.reserveBytes(reserved) {
		s.retryAfter(w)
		s.rejectEarly(w, http.StatusTooManyRequests, "capacity")
		return 0, false
	}
	return reserved, true
}

// readRequest runs step 4: it reads the body, verifies the signature over the
// raw bytes and only then parses the idempotency key and the batch. When it
// returns false the answer has been written.
func (s *Source) readRequest(w http.ResponseWriter, r *http.Request) (p parsedRequest, ok bool) {
	body, err := httpcore.ReadBody(w, r, s.cfg.MaxBodyBytes)
	if err != nil {
		var be *httpcore.BodyError
		status := http.StatusBadRequest
		if errors.As(err, &be) {
			status = be.Status
		}
		s.answer(w, status, "body")
		return p, false
	}
	if s.hmac != nil {
		// Invariant 6: nothing below parses the body until this passes.
		// guard: webhook-auth-before-parse tests=^TestWebhook_AuthBeforeParse$ pkgs=./
		if err := s.hmac.Verify(r.Header, body, s.clock()); err != nil {
			s.authFailed(w, err)
			return p, false
		}
	}
	key, err := s.idempotencyKey(r.Header)
	if err != nil {
		s.answerJSON(w, http.StatusBadRequest, "idempotency_key_invalid", CodeIdempotencyKeyInvalid)
		return p, false
	}
	hash := sha256.Sum256(body)
	payloads, err := s.split(body)
	if err != nil {
		s.answerJSON(w, http.StatusBadRequest, "batch_invalid", "http.source.batch_invalid")
		return p, false
	}
	if len(payloads) > s.cfg.MaxPending {
		s.answerJSON(w, http.StatusRequestEntityTooLarge, "batch_too_large", "http.source.batch_too_large")
		return p, false
	}
	p = parsedRequest{body: body, key: key, hash: hash, payloads: payloads}
	return p, true
}

type parsedRequest struct {
	body     []byte
	key      string
	hash     [32]byte
	payloads [][]byte
}

func (s *Source) serve(w http.ResponseWriter, r *http.Request) {
	reserved, ok := s.admit(w, r)
	if !ok {
		return
	}
	released := false
	defer func() {
		if !released {
			s.releaseBytes(reserved)
		}
	}()

	p, ok := s.readRequest(w, r)
	if !ok {
		return
	}

	// 5. Enqueue (or coalesce, replay, conflict).
	res := s.submit(r, p.key, p.hash, p.body, p.payloads, reserved)
	// When the entry was created the ledger swapped the reservation for the
	// real body size and releases it at the ack. Otherwise (coalesced,
	// replayed, conflict, full) the request holds nothing while it waits.
	if !res.holdsBytes {
		s.releaseBytes(reserved)
	}
	released = true
	switch res.kind {
	case submitReplayed:
		w.Header().Set("Conduit-Idempotent-Replay", "true")
		s.answer(w, s.cfg.SuccessStatus, "replay")
		return
	case submitConflict:
		s.answerJSON(w, http.StatusConflict, "conflict", CodeIdempotencyConflict)
		return
	case submitFull:
		s.retryAfter(w)
		s.answer(w, http.StatusTooManyRequests, "capacity")
		return
	}

	// 6. Wait for the ack.
	s.waitAndAnswer(w, r, res.e)
}

// waitAndAnswer blocks until the entry is acked or abandoned, the ack timeout
// or shutdown grace passes, or the client goes away, then answers.
func (s *Source) waitAndAnswer(w http.ResponseWriter, r *http.Request, e *entry) {
	timer := time.NewTimer(s.ackTimeout)
	defer timer.Stop()
	select {
	case <-e.done:
	case <-timer.C:
	case <-s.graceDone:
	case <-r.Context().Done():
	}

	// Invariant 1: respond 2xx only after Ack. Whatever woke the wait above,
	// the answer depends on the ledger's fact, not on which case fired.
	// guard: webhook-2xx-after-ack tests=^TestWebhook_NoTwoXXBeforeAck$ pkgs=./
	if !s.isAcked(e) {
		s.retryAfter(w)
		s.answer(w, http.StatusServiceUnavailable, "unacked")
		return
	}
	s.answer(w, s.cfg.SuccessStatus, "ok")
}

func (s *Source) isAcked(e *entry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return e.acked
}

func (s *Source) authFailed(w http.ResponseWriter, err error) {
	reason, _ := httpcore.ReasonOf(err)
	if reason == "" {
		reason = "unknown"
	}
	// Fixed body, label by reason only: never the presented value.
	s.stats.inc("auth_failed:" + string(reason))
	s.answerPlain(w, http.StatusUnauthorized, "unauthorized")
}

// rejectEarly answers a request whose body has not been read. net/http would
// otherwise read (and wait for) the unsent body before writing the status, so
// the answer is delayed until the client's read deadline and the rejection
// does not shed load. Connection: close makes it answer at once.
func (s *Source) rejectEarly(w http.ResponseWriter, status int, label string) {
	w.Header().Set("Connection", "close")
	s.answer(w, status, label)
}

func (s *Source) answer(w http.ResponseWriter, status int, label string) {
	s.stats.inc(strconv.Itoa(status) + ":" + label)
	w.WriteHeader(status)
}

func (s *Source) answerPlain(w http.ResponseWriter, status int, body string) {
	s.stats.inc(strconv.Itoa(status))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body + "\n"))
}

// answerJSON writes a fixed, machine-readable error body: {"code": "..."}.
func (s *Source) answerJSON(w http.ResponseWriter, status int, label, code string) {
	s.stats.inc(strconv.Itoa(status) + ":" + label)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"code":"` + code + `"}` + "\n"))
}

// retryAfter sets Retry-After from the fill level: 1 s when idle, up to 30 s
// when full. It reads no request data.
func (s *Source) retryAfter(w http.ResponseWriter) {
	s.mu.Lock()
	fill := float64(s.pendingRecords) / float64(s.cfg.MaxPending)
	s.mu.Unlock()
	secs := 1 + int(fill*29)
	if secs > 30 {
		secs = 30
	}
	w.Header().Set("Retry-After", strconv.Itoa(secs))
}

// idempotencyKey returns the sender's key: the configured header, else the
// Standard Webhooks id. Empty means the request carries none.
func (s *Source) idempotencyKey(h http.Header) (string, error) {
	for _, name := range []string{s.cfg.IdempotencyHeader, "webhook-id"} {
		if name == "" {
			continue
		}
		if v := h.Get(name); v != "" {
			return ParseIdempotencyKey(v)
		}
	}
	return "", nil
}

// ParseIdempotencyKey validates an idempotency key: 1 to 255 visible ASCII
// bytes after trimming surrounding spaces.
func ParseIdempotencyKey(v string) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" || len(v) > 255 {
		return "", webhookErr(CodeIdempotencyKeyInvalid, "", "send a key of 1 to 255 visible ASCII characters", "idempotency key has length %d", len(v))
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7e {
			return "", webhookErr(CodeIdempotencyKeyInvalid, "", "send a key of visible ASCII characters", "idempotency key has a non-visible character")
		}
	}
	return v, nil
}

// split turns the body into the payloads of its records.
func (s *Source) split(body []byte) ([][]byte, error) {
	switch s.cfg.BatchMode {
	case batchNDJSON:
		var out [][]byte
		sc := bufio.NewScanner(bytes.NewReader(body))
		sc.Buffer(make([]byte, 0, 64<<10), len(body)+1)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			out = append(out, append([]byte(nil), line...))
		}
		if err := sc.Err(); err != nil {
			return nil, err
		}
		if len(out) == 0 {
			return nil, errors.New("empty batch")
		}
		return out, nil
	case batchJSONArray:
		var raw []json.RawMessage
		if err := json.Unmarshal(body, &raw); err != nil {
			return nil, err
		}
		if len(raw) == 0 {
			return nil, errors.New("empty batch")
		}
		out := make([][]byte, len(raw))
		for i, m := range raw {
			out[i] = []byte(m)
		}
		return out, nil
	default:
		return [][]byte{body}, nil
	}
}

// ---------------------------------------------------------------------------
// The ledger
// ---------------------------------------------------------------------------

type submitKind int

const (
	submitCreated submitKind = iota
	submitCoalesced
	submitReplayed
	submitConflict
	submitFull
)

type submitResult struct {
	kind submitKind
	e    *entry
	// holdsBytes reports that the ledger took over the byte reservation (and
	// trimmed it to the real body size), so the handler must not release it.
	holdsBytes bool
}

// reserveBytes claims capacity before the body is read.
func (s *Source) reserveBytes(n int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.torndown || s.pendingRecords >= s.cfg.MaxPending || s.pendingBytes+n > s.cfg.MaxPendingBytes {
		return false
	}
	s.pendingBytes += n
	return true
}

func (s *Source) releaseBytes(n int64) {
	s.mu.Lock()
	s.pendingBytes -= n
	s.mu.Unlock()
}

// submit decides what a read, authenticated request becomes, atomically with
// the ledger so a retry cannot slip between the in-flight check and the cache.
func (s *Source) submit(r *http.Request, key string, hash [32]byte, body []byte, payloads [][]byte, reserved int64) submitResult {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()

	if key != "" {
		// In-flight coalescing: same key, same body attaches to the first
		// request's record and waits for its one ack.
		if e, ok := s.inflight[key]; ok {
			// guard: webhook-dedup-body-match tests=^TestWebhook_SameKeyDifferentBodyIs409$ pkgs=./
			if subtle.ConstantTimeCompare(e.bodyHash[:], hash[:]) != 1 {
				s.stats.inc("idempotency_conflict:inflight")
				return submitResult{kind: submitConflict}
			}
			s.stats.inc("coalesced")
			return submitResult{kind: submitCoalesced, e: e}
		}
		// Recently acked: the same fact the sender would have been told the
		// first time, and only for the same body.
		if h, ok := s.cache.get(key, now); ok {
			// guard: webhook-dedup-body-match-acked tests=^TestWebhook_SameKeyDifferentBodyIs409$ pkgs=./
			if subtle.ConstantTimeCompare(h[:], hash[:]) != 1 {
				s.stats.inc("idempotency_conflict:acked")
				return submitResult{kind: submitConflict}
			}
			return submitResult{kind: submitReplayed}
		}
	}

	if s.torndown || s.pendingRecords+len(payloads) > s.cfg.MaxPending {
		return submitResult{kind: submitFull}
	}

	// Swap the reservation for the real size.
	s.pendingBytes += int64(len(body)) - reserved

	e := &entry{
		key: key, bodyHash: hash, bytes: int64(len(body)), records: len(payloads),
		remaining: len(payloads), done: make(chan struct{}),
	}
	for i, p := range payloads {
		s.seq++
		pos := opencdc.Position(fmt.Sprintf(`{"v":1,"epoch":%q,"seq":%d}`, s.epoch, s.seq))
		s.ledger[string(pos)] = e
		s.queue = append(s.queue, queuedRecord{rec: s.record(r, key, hash, pos, p, i, len(payloads)), e: e})
	}
	s.pendingRecords += len(payloads)
	if key != "" {
		s.inflight[key] = e
	}
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return submitResult{kind: submitCreated, e: e, holdsBytes: true}
}

func (s *Source) record(r *http.Request, key string, hash [32]byte, pos opencdc.Position, payload []byte, i, n int) opencdc.Record {
	meta := opencdc.Metadata{
		"http.method":      r.Method,
		"http.path":        r.URL.Path,
		"http.sender":      s.profile.name,
		"http.body_sha256": hex.EncodeToString(hash[:]),
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		meta["http.content_type"] = ct
	}
	if key != "" {
		meta["http.idempotency_key"] = key
	}
	if n > 1 || s.cfg.BatchMode != batchNone {
		meta["http.batch.index"] = strconv.Itoa(i)
		meta["http.batch.size"] = strconv.Itoa(n)
	}
	for _, h := range s.cfg.MetadataHeaders {
		if v := r.Header.Get(strings.TrimSpace(h)); v != "" {
			meta["http.header."+strings.ToLower(strings.TrimSpace(h))] = v
		}
	}
	meta.SetReadAt(s.now())
	rec := opencdc.Record{
		Position:  pos,
		Operation: opencdc.OperationCreate,
		Metadata:  meta,
		Payload:   opencdc.Change{After: opencdc.RawData(append([]byte(nil), payload...))},
	}
	if key != "" {
		k := key
		if n > 1 {
			k = key + "#" + strconv.Itoa(i)
		}
		rec.Key = opencdc.RawData(k)
	}
	return rec
}

// Read implements the source side: it blocks until a request has put a record
// in the ledger, or ctx is cancelled (the stop signal), in which case buffered
// records are returned first.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	for {
		s.mu.Lock()
		if len(s.queue) > 0 {
			q := s.queue[0]
			s.queue[0] = queuedRecord{}
			s.queue = s.queue[1:]
			more := len(s.queue) > 0
			s.mu.Unlock()
			if more {
				select {
				case s.notify <- struct{}{}:
				default:
				}
			}
			return q.rec, nil
		}
		s.mu.Unlock()
		select {
		case <-s.notify:
		case <-ctx.Done():
			// Only a cancellation is the stop signal; a deadline on this call
			// is not.
			if errors.Is(ctx.Err(), context.Canceled) {
				s.beginDrain()
			}
			return opencdc.Record{}, ctx.Err()
		}
	}
}

// Ack records that Conduit durably handled the record at position. When the
// last record of a request is acked the request's handler may answer 2xx.
func (s *Source) Ack(_ context.Context, position opencdc.Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.ledger[string(position)]
	if !ok {
		// An ack for a position this process never issued, or already
		// acked: accounting is off, so stop loudly instead of guessing.
		return webhookErr(CodeUnknownPosition, "", "this is a bug in the pipeline or the connector: restart the pipeline and report it",
			"ack for unknown position %q", string(position))
	}
	delete(s.ledger, string(position))
	e.remaining--
	if e.remaining > 0 {
		return nil
	}
	e.acked = true
	s.finishLocked(e)
	if e.key != "" {
		// A key enters the cache only here, at the ack, never before: the
		// cache answers 200 for a retry, and that is only true once acked.
		// guard: webhook-dedup-insert-at-ack tests=^TestWebhook_DedupInsertedAtAck$ pkgs=./
		s.cache.put(e.key, e.bodyHash, s.now())
	}
	return nil
}

// finishLocked releases an entry's capacity and wakes its waiters. mu is held.
func (s *Source) finishLocked(e *entry) {
	if e.closed {
		return
	}
	e.closed = true
	s.pendingRecords -= e.records
	s.pendingBytes -= e.bytes
	if e.key != "" && s.inflight[e.key] == e {
		delete(s.inflight, e.key)
	}
	close(e.done)
}

// Teardown stops the listener. Requests whose records were never acked are
// answered 503 now; after Teardown there are no more Ack calls, so waiting
// would only delay the sender's retry.
func (s *Source) Teardown(ctx context.Context) error {
	s.beginDrain()
	s.mu.Lock()
	s.torndown = true
	abandoned := 0
	for pos, e := range s.ledger {
		delete(s.ledger, pos)
		if !e.closed {
			abandoned++
			// guard: webhook-teardown-abandons-unacked tests=^TestWebhook_TeardownAnswers503Promptly$ pkgs=./
			s.finishLocked(e)
		}
	}
	s.queue = nil
	s.mu.Unlock()
	if abandoned > 0 {
		s.log.Warn().Int("requests", abandoned).Msg("webhook source torn down with requests unacknowledged; they were answered 503 and the sender will retry")
	}
	if s.srv == nil {
		return nil
	}
	shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.srv.Shutdown(shutCtx); err != nil {
		return fmt.Errorf("stopping the webhook listener: %w", err)
	}
	return nil
}
