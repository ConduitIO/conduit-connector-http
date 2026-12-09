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
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore/httpcoretest"
	"github.com/conduitio/conduit-commons/opencdc"
)

// collector gathers the outcomes of many in-flight requests.
type collector struct {
	mu  sync.Mutex
	res map[string]result
}

func newCollector() *collector { return &collector{res: map[string]result{}} }

func (c *collector) start(h *whHarness, id, body string, hdr map[string]string) {
	go func() {
		r := h.postSync(body, hdr)
		c.mu.Lock()
		c.res[id] = r
		c.mu.Unlock()
	}()
}

func (c *collector) get(id string) (result, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.res[id]
	return r, ok
}

func (c *collector) wait(t *testing.T, id string, d time.Duration) result {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if r, ok := c.get(id); ok {
			return r
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("no response for %s within %s", id, d)
	return result{}
}

// TestWebhook_NoTwoXXBeforeAck is the headline test (design, test plan). N
// concurrent requests are held by a pipeline that acks only when the test
// says so. A sender may hear a 2xx only after its record's ack; a sender
// whose record is never acked hears a non-2xx.
func TestWebhook_NoTwoXXBeforeAck(t *testing.T) {
	const n = 12
	h := newHarness(t, map[string]string{"ackTimeout": "1500ms", "shutdownGrace": "30s"})
	c := newCollector()
	for i := 0; i < n; i++ {
		c.start(h, strconv.Itoa(i), "event-"+strconv.Itoa(i), nil)
	}
	recs := map[string]opencdc.Record{}
	for i := 0; i < n; i++ {
		rec := h.mustRead()
		recs[strings.TrimPrefix(string(rec.Payload.After.Bytes()), "event-")] = rec
	}

	// Nothing is acked: nobody has been answered.
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < n; i++ {
		if r, ok := c.get(strconv.Itoa(i)); ok {
			t.Fatalf("request %d answered %d before any ack", i, r.status)
		}
	}

	// Ack the even requests one at a time. Each answers 2xx, after its ack.
	ackStart := map[string]time.Time{}
	for i := 0; i < n; i += 2 {
		id := strconv.Itoa(i)
		ackStart[id] = time.Now()
		h.ack(recs[id])
		r := c.wait(t, id, 2*time.Second)
		if !is2xx(r) {
			t.Fatalf("acked request %d got %+v", i, r)
		}
		if r.at.Before(ackStart[id]) {
			t.Fatalf("request %d answered before its ack", i)
		}
	}
	// The odd requests were never acked: they get 503 at the ack timeout.
	for i := 1; i < n; i += 2 {
		r := c.wait(t, strconv.Itoa(i), 5*time.Second)
		if r.err != nil || r.status != http.StatusServiceUnavailable {
			t.Fatalf("unacked request %d got %+v, want 503", i, r)
		}
		if r.header.Get("Retry-After") == "" {
			t.Fatalf("503 for request %d has no Retry-After", i)
		}
	}
	// And no 2xx was ever written for a request without an ack.
	for id, r := range c.res {
		if is2xx(r) {
			if _, ok := ackStart[id]; !ok {
				t.Fatalf("request %s got 2xx and was never acked", id)
			}
		}
	}
}

// TestWebhook_AckAfterTimeoutStillCommits is the "response times out but the
// write commits" case: the sender hears 503, the record is then acked, and the
// sender's retry (same key) is answered 200 as a replay with no second record.
func TestWebhook_AckAfterTimeoutStillCommits(t *testing.T) {
	h := newHarness(t, map[string]string{"ackTimeout": "200ms"})
	hdr := map[string]string{"Idempotency-Key": "evt-1"}
	first := h.post("payload", hdr)
	rec := h.mustRead()
	r := expect(t, first, 3*time.Second)
	if r.status != http.StatusServiceUnavailable {
		t.Fatalf("got %+v, want 503 at the ack timeout", r)
	}
	h.ack(rec) // the write commits after the response timed out
	retry := h.postSync("payload", hdr)
	if retry.status != http.StatusOK || retry.header.Get("Conduit-Idempotent-Replay") != "true" {
		t.Fatalf("retry got %+v, want a replayed 200", retry)
	}
	if _, ok := h.read(150 * time.Millisecond); ok {
		t.Fatal("the retry created a second record")
	}
}

// TestWebhook_TeardownAnswers503Promptly: a request whose record is never
// acked is answered 503 when the source is torn down, long before the ack
// timeout, and never 2xx.
func TestWebhook_TeardownAnswers503Promptly(t *testing.T) {
	h := newHarness(t, map[string]string{"ackTimeout": "9s", "shutdownGrace": "30s"})
	ch := h.post("x", nil)
	h.mustRead()
	start := time.Now()
	go func() { _ = h.src.Teardown(context.Background()) }()
	r := expect(t, ch, 3*time.Second)
	if r.err != nil || r.status != http.StatusServiceUnavailable {
		t.Fatalf("got %+v, want 503", r)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("teardown took %s to answer", time.Since(start))
	}
}

// TestWebhook_StopDrains: after the stop signal new requests get 503 and
// requests in flight may still be acked and answered 2xx; after the grace the
// rest get 503.
func TestWebhook_StopDrains(t *testing.T) {
	h := newHarness(t, map[string]string{"ackTimeout": "9s", "shutdownGrace": "700ms"})
	acked := h.post("will-be-acked", nil)
	late := h.post("never-acked", nil)
	r1, r2 := h.mustRead(), h.mustRead()
	if string(r1.Payload.After.Bytes()) != "will-be-acked" {
		r1, r2 = r2, r1 // arrival order is not guaranteed; r2 is left unacked
	}
	_ = r2
	h.cancel() // the stop signal
	time.Sleep(50 * time.Millisecond)
	if r := h.postSync("new", nil); r.status != http.StatusServiceUnavailable {
		t.Fatalf("new request while draining got %+v, want 503", r)
	}
	h.ack(r1) // acks still flow while draining
	if r := expect(t, acked, 2*time.Second); !is2xx(r) {
		t.Fatalf("acked request while draining got %+v", r)
	}
	r := expect(t, late, 3*time.Second)
	if r.status != http.StatusServiceUnavailable {
		t.Fatalf("unacked request after the grace got %+v, want 503", r)
	}
}

func TestWebhook_BatchWaitsForAllRecords(t *testing.T) {
	h := newHarness(t, map[string]string{"batchMode": "ndjson", "ackTimeout": "3s"})
	ch := h.post("{\"a\":1}\n\n{\"a\":2}\n{\"a\":3}\n", map[string]string{"Idempotency-Key": "k"})
	var recs []opencdc.Record
	for i := 0; i < 3; i++ {
		recs = append(recs, h.mustRead())
	}
	for i, want := range []string{`{"a":1}`, `{"a":2}`, `{"a":3}`} {
		if got := string(recs[i].Payload.After.Bytes()); got != want {
			t.Fatalf("record %d: %q want %q (order must be kept)", i, got, want)
		}
		if string(recs[i].Key.Bytes()) != "k#"+strconv.Itoa(i) {
			t.Fatalf("record %d key %q", i, recs[i].Key.Bytes())
		}
		if recs[i].Metadata["http.batch.size"] != "3" || recs[i].Metadata["http.batch.index"] != strconv.Itoa(i) {
			t.Fatalf("batch metadata: %v", recs[i].Metadata)
		}
	}
	h.ack(recs[0])
	h.ack(recs[2])
	if r, p := pending(ch, 200*time.Millisecond); !p {
		t.Fatalf("answered %+v with a record still unacked", r)
	}
	h.ack(recs[1])
	if r := expect(t, ch, 2*time.Second); !is2xx(r) {
		t.Fatalf("got %+v", r)
	}
}

func TestWebhook_JSONArrayBatch(t *testing.T) {
	h := newHarness(t, map[string]string{"batchMode": "json-array"})
	ch := h.post(`[{"a":1}, "two", 3]`, nil)
	for _, want := range []string{`{"a":1}`, `"two"`, `3`} {
		rec := h.mustRead()
		if got := string(rec.Payload.After.Bytes()); got != want {
			t.Fatalf("got %q want %q", got, want)
		}
		h.ack(rec)
	}
	if r := expect(t, ch, 2*time.Second); !is2xx(r) {
		t.Fatalf("got %+v", r)
	}
	// Malformed and empty batches are 400 and create nothing.
	for _, bad := range []string{`not json`, `[]`, `{"a":1}`} {
		if r := h.postSync(bad, nil); r.status != http.StatusBadRequest {
			t.Fatalf("%q: got %+v", bad, r)
		}
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a malformed batch created a record")
	}
}

func TestWebhook_RecordShapeAndPositions(t *testing.T) {
	h := newHarness(t, map[string]string{"metadataHeaders": "X-Event-Type", "successStatus": "201"})
	ch := h.post(`{"hello":"world"}`, map[string]string{
		"Content-Type": "application/json", "X-Event-Type": "order.created", "Idempotency-Key": "id-7"})
	rec := h.mustRead()
	h.ack(rec)
	if r := expect(t, ch, 2*time.Second); r.status != 201 {
		t.Fatalf("got %+v, want the configured 201", r)
	}
	if rec.Operation != opencdc.OperationCreate || string(rec.Payload.After.Bytes()) != `{"hello":"world"}` {
		t.Fatalf("record: %+v", rec)
	}
	for k, want := range map[string]string{
		"http.method": "POST", "http.path": "/", "http.sender": "custom", "http.content_type": "application/json",
		"http.idempotency_key": "id-7", "http.header.x-event-type": "order.created",
	} {
		if rec.Metadata[k] != want {
			t.Errorf("metadata %s = %q, want %q", k, rec.Metadata[k], want)
		}
	}
	if len(rec.Metadata["http.body_sha256"]) != 64 || string(rec.Key.Bytes()) != "id-7" {
		t.Errorf("metadata/key: %v %q", rec.Metadata, rec.Key.Bytes())
	}
	// Positions are unique and carry the versioned shape.
	c1 := h.post("a", nil)
	r1 := h.mustRead()
	c2 := h.post("b", nil)
	r2 := h.mustRead()
	if r1.Position.String() == r2.Position.String() || !strings.HasPrefix(string(r1.Position), `{"v":1,"epoch":"`) {
		t.Fatalf("positions: %s %s", r1.Position, r2.Position)
	}
	h.ack(r1)
	h.ack(r2)
	expect(t, c1, time.Second)
	expect(t, c2, time.Second)
}

func TestWebhook_AckOfUnknownPositionFailsLoudly(t *testing.T) {
	h := newHarness(t, nil)
	err := h.src.Ack(context.Background(), opencdc.Position(`{"v":1,"epoch":"other","seq":1}`))
	var ce *httpcore.Error
	if err == nil || !asCoded(err, &ce) || ce.Code != CodeUnknownPosition {
		t.Fatalf("got %v", err)
	}
	// A double ack is the same accounting error.
	ch := h.post("x", nil)
	rec := h.mustRead()
	h.ack(rec)
	expect(t, ch, time.Second)
	if err := h.src.Ack(context.Background(), rec.Position); err == nil {
		t.Fatal("double ack accepted")
	}
}

func TestWebhook_Admission(t *testing.T) {
	h := newHarness(t, map[string]string{"maxBodyBytes": "64", "maxPendingBytes": "1024", "listen.path": "/hooks/in"})
	do := func(method, path string, body io.Reader, hdr map[string]string) int {
		req, _ := http.NewRequestWithContext(context.Background(), method, h.url+path, body)
		req.Header.Set("Authorization", "Bearer tok")
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	if c := do(http.MethodPost, "/other", strings.NewReader("x"), nil); c != 404 {
		t.Errorf("wrong path: %d", c)
	}
	if c := do(http.MethodGet, "/hooks/in", nil, nil); c != 405 {
		t.Errorf("wrong method: %d", c)
	}
	if c := do(http.MethodPost, "/hooks/in", strings.NewReader(strings.Repeat("a", 65)), nil); c != 413 {
		t.Errorf("declared too large: %d", c)
	}
	// A chunked body over the limit is cut off by the reader, not buffered.
	if c := do(http.MethodPost, "/hooks/in", io.NopCloser(strings.NewReader(strings.Repeat("a", 65))), nil); c != 413 {
		t.Errorf("chunked too large: %d", c)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a refused request created a record")
	}
}

// TestWebhook_HeaderAuthBeforeCapacity: bearer, basic and mTLS authenticate
// before capacity, so a flood of unauthenticated requests gets 401 and spends
// none, while an authenticated request at capacity is told 429.
func TestWebhook_HeaderAuthBeforeCapacity(t *testing.T) {
	h := newHarness(t, map[string]string{"maxPending": "1", "ackTimeout": "3s"})
	held := h.post("fills the only slot", nil)
	rec := h.mustRead()
	for i := 0; i < 20; i++ {
		r := h.postSync("flood", map[string]string{"Authorization": "Bearer wrong"})
		if r.status != http.StatusUnauthorized {
			t.Fatalf("unauthenticated request at capacity got %+v, want 401 (a 429 would tell it something)", r)
		}
	}
	if r := h.postSync("authentic", nil); r.status != http.StatusTooManyRequests || r.header.Get("Retry-After") == "" {
		t.Fatalf("authenticated request at capacity got %+v, want 429 with Retry-After", r)
	}
	h.ack(rec)
	expect(t, held, 2*time.Second)
	// The slot is free again.
	next := h.post("after", nil)
	h.ack(h.mustRead())
	if r := expect(t, next, 2*time.Second); !is2xx(r) {
		t.Fatalf("got %+v", r)
	}
	st := h.inner.webhook.Stats()
	if st["auth_failed:mismatch"] != 20 {
		t.Fatalf("stats: %v", st)
	}
}

// TestWebhook_CapacityBeforeBody: in an HMAC mode capacity is checked before
// the body is read. A client that announces a body and never sends it is
// answered 429 at capacity, not left holding the connection.
func TestWebhook_CapacityBeforeBody(t *testing.T) {
	h := newHarness(t, map[string]string{
		"auth.mode": "hmac", "auth.bearer.tokens": "", "auth.hmac.scheme": "github", "auth.hmac.secrets": "s3cret",
		"maxPending": "1", "maxBodyBytes": "100", "maxPendingBytes": "150", "ackTimeout": "3s",
	})
	cfg := httpcore.HMACConfig{Scheme: httpcore.SchemeGitHub}
	signed := func(body string) map[string]string {
		hd := http.Header{}
		httpcoretest.Sign(cfg, "s3cret", hd, []byte(body), time.Now(), "")
		return map[string]string{"X-Hub-Signature-256": hd.Get("X-Hub-Signature-256"), "Authorization": ""}
	}
	held := h.post("first", signed("first"))
	rec := h.mustRead()

	// Raw connection: headers say 10 bytes follow; none are sent.
	conn := dialTCP(t, h.inner.webhook.Addr())
	_, _ = conn.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\nX-Hub-Signature-256: sha256=00\r\n\r\n"))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 64)
	nr, err := conn.Read(buf)
	if err != nil || !strings.HasPrefix(string(buf[:nr]), "HTTP/1.1 429") {
		t.Fatalf("at capacity with an unsent body: read %q err %v, want 429 without waiting for the body", buf[:nr], err)
	}
	h.ack(rec)
	expect(t, held, 2*time.Second)
}

// TestWebhook_ChunkedRequestReservesWorstCase: a chunked request, whose size is
// unknown, reserves maxBodyBytes before its body is read.
func TestWebhook_ChunkedRequestReservesWorstCase(t *testing.T) {
	h := newHarness(t, map[string]string{"maxBodyBytes": "100", "maxPendingBytes": "150", "ackTimeout": "3s"})
	// First chunked request: sends headers and a first chunk, then stalls.
	c1 := dialTCP(t, h.inner.webhook.Addr())
	_, _ = c1.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n"))
	time.Sleep(100 * time.Millisecond) // it has reserved 100 of 150

	// A second chunked request would need 100 more: 429.
	c2 := dialTCP(t, h.inner.webhook.Addr())
	_, _ = c2.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok\r\nTransfer-Encoding: chunked\r\n\r\n"))
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 32)
	nr, _ := c2.Read(buf)
	if !strings.HasPrefix(string(buf[:nr]), "HTTP/1.1 429") {
		t.Fatalf("second chunked request: %q, want 429", buf[:nr])
	}
	// A request with a small declared length still fits in the remaining 50.
	small := h.post(strings.Repeat("s", 40), nil)
	h.ack(h.mustRead())
	if r := expect(t, small, 2*time.Second); !is2xx(r) {
		t.Fatalf("small request: %+v", r)
	}
}

func TestWebhook_BoundedMemory(t *testing.T) {
	h := newHarness(t, map[string]string{"maxPending": "3", "ackTimeout": "5s"})
	var chs []<-chan result
	for i := 0; i < 3; i++ {
		chs = append(chs, h.post(fmt.Sprintf("e%d", i), nil))
	}
	var recs []opencdc.Record
	for i := 0; i < 3; i++ {
		recs = append(recs, h.mustRead())
	}
	if r := h.postSync("overflow", nil); r.status != 429 {
		t.Fatalf("got %+v, want 429 at maxPending", r)
	}
	// A batch that could never fit is refused for good, not 429-retried.
	hb := newHarness(t, map[string]string{"maxPending": "2", "batchMode": "ndjson"})
	if r := hb.postSync("1\n2\n3\n", nil); r.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %+v, want 413", r)
	}
	for _, rec := range recs {
		h.ack(rec)
	}
	for _, ch := range chs {
		expect(t, ch, 2*time.Second)
	}
	pr, pb := h.inner.webhook.Pending()
	if pr != 0 || pb != 0 {
		t.Fatalf("capacity leaked: %d records, %d bytes", pr, pb)
	}
}

// TestWebhook_AuthBeforeParse: a forged batch request never reaches the batch
// parser (401, not 400), and a genuine one with a broken body is 400.
func TestWebhook_AuthBeforeParse(t *testing.T) {
	h := newHarness(t, map[string]string{
		"auth.mode": "hmac", "auth.bearer.tokens": "", "auth.hmac.scheme": "github", "auth.hmac.secrets": "s3cret",
		"batchMode": "json-array",
	})
	cfg := httpcore.HMACConfig{Scheme: httpcore.SchemeGitHub}
	sign := func(secret, body string) map[string]string {
		hd := http.Header{}
		httpcoretest.Sign(cfg, secret, hd, []byte(body), time.Now(), "")
		return map[string]string{"X-Hub-Signature-256": hd.Get("X-Hub-Signature-256"), "Authorization": ""}
	}
	const broken = `[not json`
	if r := h.postSync(broken, sign("wrong", broken)); r.status != 401 || strings.Contains(r.body, "batch") {
		t.Fatalf("forged and malformed got %+v, want 401 only", r)
	}
	if r := h.postSync(broken, nil); r.status != 401 {
		t.Fatalf("unsigned got %+v", r)
	}
	if r := h.postSync(broken, sign("s3cret", broken)); r.status != 400 {
		t.Fatalf("signed but malformed got %+v, want 400", r)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a refused request created a record")
	}
	st := h.inner.webhook.Stats()
	if st["auth_failed:mismatch"] != 1 || st["auth_failed:missing"] != 1 {
		t.Fatalf("stats: %v", st)
	}
}

func TestWebhook_SignedSenders(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name string
		over map[string]string
		cfg  httpcore.HMACConfig
		prof string
	}{
		{"stripe", map[string]string{"auth.hmac.scheme": "stripe", "sender.profile": "stripe"}, httpcore.HMACConfig{Scheme: httpcore.SchemeStripe}, "stripe"},
		{"standard", map[string]string{"auth.hmac.scheme": "standard", "sender.profile": "standard"}, httpcore.HMACConfig{Scheme: httpcore.SchemeStandard}, "standard"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			over := map[string]string{"auth.mode": "hmac", "auth.bearer.tokens": "", "auth.hmac.secrets": "old, s3cret"}
			for k, v := range tc.over {
				over[k] = v
			}
			h := newHarness(t, over)
			sign := func(ts time.Time) map[string]string {
				hd := http.Header{}
				httpcoretest.Sign(tc.cfg, "s3cret", hd, []byte("body"), ts, "msg_1")
				out := map[string]string{"Authorization": ""}
				for k := range hd {
					out[k] = hd.Get(k)
				}
				return out
			}
			if r := h.postSync("body", sign(now.Add(-time.Hour))); r.status != 401 {
				t.Fatalf("stale signature got %+v, want 401", r)
			}
			ch := h.post("body", sign(now))
			h.ack(h.mustRead())
			if r := expect(t, ch, 2*time.Second); !is2xx(r) {
				t.Fatalf("got %+v", r)
			}
			if h.inner.webhook.Stats()["auth_failed:stale"] != 1 {
				t.Fatalf("stats: %v", h.inner.webhook.Stats())
			}
		})
	}
}

func TestWebhook_UnauthenticatedOnLoopback(t *testing.T) {
	h := newHarness(t, map[string]string{"auth.mode": "none", "allowUnauthenticated": "true", "auth.bearer.tokens": ""})
	ch := h.post("x", map[string]string{"Authorization": ""})
	h.ack(h.mustRead())
	if r := expect(t, ch, 2*time.Second); !is2xx(r) {
		t.Fatalf("got %+v", r)
	}
}

func TestWebhook_PerIPLimit(t *testing.T) {
	h := newHarness(t, map[string]string{"maxRequestsPerSecondPerIP": "0.001"})
	got429 := false
	for i := 0; i < 30 && !got429; i++ {
		ch := h.post(strconv.Itoa(i), nil)
		if rec, ok := h.read(300 * time.Millisecond); ok {
			h.ack(rec)
		}
		if r := expect(t, ch, 3*time.Second); r.status == 429 {
			got429 = true
		}
	}
	if !got429 {
		t.Fatal("the per-IP limiter never limited")
	}
}

// -- Dedup -------------------------------------------------------------------

// TestWebhook_SameKeyDifferentBodyIs409: the same idempotency key with a
// different body, in flight and after the ack, is never 2xx, never a record,
// and does not disturb the original request.
func TestWebhook_SameKeyDifferentBodyIs409(t *testing.T) {
	h := newHarness(t, map[string]string{"ackTimeout": "5s"})
	key := map[string]string{"Idempotency-Key": "K"}
	first := h.post("body-A", key)
	rec := h.mustRead()

	// In flight.
	r := h.postSync("body-B", key)
	if r.status != http.StatusConflict || !strings.Contains(r.body, CodeIdempotencyConflict) {
		t.Fatalf("in flight: got %+v, want 409 %s", r, CodeIdempotencyConflict)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a conflicting request created a record")
	}
	// The original is unaffected.
	h.ack(rec)
	if r := expect(t, first, 2*time.Second); !is2xx(r) {
		t.Fatalf("original got %+v", r)
	}
	// After the ack.
	if r := h.postSync("body-B", key); r.status != http.StatusConflict {
		t.Fatalf("after ack: got %+v, want 409", r)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a conflicting request created a record")
	}
	// The same body is a replay.
	if r := h.postSync("body-A", key); r.status != 200 || r.header.Get("Conduit-Idempotent-Replay") != "true" {
		t.Fatalf("same body after ack: %+v", r)
	}
}

// TestWebhook_DedupInsertedAtAck: a key is remembered only once acked. Before
// the ack a retry coalesces onto the first request (one record, one ack, two
// 2xx); it is never answered 200 from the cache.
func TestWebhook_DedupInsertedAtAck(t *testing.T) {
	h := newHarness(t, map[string]string{"ackTimeout": "5s"})
	key := map[string]string{"Idempotency-Key": "K2"}
	first := h.post("same", key)
	rec := h.mustRead()
	second := h.post("same", key)
	if r, p := pending(second, 300*time.Millisecond); !p {
		t.Fatalf("retry before the ack was answered %+v (a cache insert before the ack)", r)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("the retry created a second record")
	}
	h.ack(rec)
	for i, ch := range []<-chan result{first, second} {
		if r := expect(t, ch, 2*time.Second); !is2xx(r) {
			t.Fatalf("request %d got %+v", i, r)
		}
	}
	// After the ack a retry is an immediate replay and creates nothing.
	if r := h.postSync("same", key); r.status != 200 || r.header.Get("Conduit-Idempotent-Replay") != "true" {
		t.Fatalf("got %+v", r)
	}
	if _, ok := h.read(100 * time.Millisecond); ok {
		t.Fatal("a replay created a record")
	}
	st := h.inner.webhook.Stats()
	if st["coalesced"] != 1 {
		t.Fatalf("stats: %v", st)
	}
}

func TestWebhook_DedupWindowExpiresAndRequestsWithoutKeyNeverDedup(t *testing.T) {
	h := newHarness(t, map[string]string{"dedupWindow": "150ms"})
	var offset atomic.Int64 // nanoseconds added to the wall clock
	h.inner.webhook.SetClock(func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
	key := map[string]string{"Idempotency-Key": "K3"}
	ch := h.post("p", key)
	h.ack(h.mustRead())
	expect(t, ch, 2*time.Second)
	offset.Store(int64(time.Second)) // past the window
	ch = h.post("p", key)
	rec := h.mustRead() // a fresh record: the window expired
	h.ack(rec)
	expect(t, ch, 2*time.Second)
	// No key: two identical requests are two records.
	for i := 0; i < 2; i++ {
		ch := h.post("same-no-key", nil)
		h.ack(h.mustRead())
		expect(t, ch, 2*time.Second)
	}
}

func TestWebhook_StandardWebhookIDIsTheKey(t *testing.T) {
	h := newHarness(t, nil)
	ch := h.post("x", map[string]string{"webhook-id": "msg_9"})
	rec := h.mustRead()
	if rec.Metadata["http.idempotency_key"] != "msg_9" {
		t.Fatalf("metadata: %v", rec.Metadata)
	}
	h.ack(rec)
	expect(t, ch, 2*time.Second)
	if r := h.postSync("x", map[string]string{"Idempotency-Key": "bad key with spaces"}); r.status != 400 || !strings.Contains(r.body, CodeIdempotencyKeyInvalid) {
		t.Fatalf("got %+v", r)
	}
}

// TestWebhook_DuplicateAfterRestartIsKeyed is the expected-duplicate case
// (webhook.duplicate_after_restart): the cache is lost on restart, so a retry
// after a restart is a second record, but it carries the same key and body
// hash, so a downstream upsert or the key makes it detectable and harmless.
func TestWebhook_DuplicateAfterRestartIsKeyed(t *testing.T) {
	key := map[string]string{"Idempotency-Key": "K4"}
	var metas []map[string]string
	for run := 0; run < 2; run++ { // run 1 is "after the restart"
		h := newHarness(t, nil)
		ch := h.post("payload", key)
		rec := h.mustRead()
		metas = append(metas, rec.Metadata)
		h.ack(rec)
		if r := expect(t, ch, 2*time.Second); !is2xx(r) {
			t.Fatalf("run %d: %+v", run, r)
		}
	}
	if metas[0]["http.idempotency_key"] != "K4" || metas[0]["http.idempotency_key"] != metas[1]["http.idempotency_key"] ||
		metas[0]["http.body_sha256"] != metas[1]["http.body_sha256"] {
		t.Fatalf("the duplicate is not detectable by key and hash: %v", metas)
	}
}
