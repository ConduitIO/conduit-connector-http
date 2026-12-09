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

package delivery_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/delivery"
	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
)

type script struct {
	mu      sync.Mutex
	n       int
	handler func(n int, w http.ResponseWriter, r *http.Request)
	keys    []string
	bodies  []string
}

func (s *script) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.n++
	n := s.n
	s.keys = append(s.keys, r.Header.Get("Idempotency-Key"))
	b := make([]byte, 64)
	nr, _ := r.Body.Read(b)
	s.bodies = append(s.bodies, string(b[:nr]))
	s.mu.Unlock()
	s.handler(n, w, r)
}

func (s *script) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

type fakeTime struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func (f *fakeTime) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeTime) Sleep(_ context.Context, d time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sleeps = append(f.sleeps, d)
	f.now = f.now.Add(d)
	return nil
}

func newDeliverer(t *testing.T, srv *httptest.Server, mod func(*delivery.Config)) (*delivery.Deliverer, *fakeTime) {
	t.Helper()
	pin, err := httpcore.NewHostPin(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	ft := &fakeTime{now: time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)}
	cfg := delivery.Config{
		Method: http.MethodPost, Timeout: 2 * time.Second, MaxRetries: 5, RetryBudget: time.Minute,
		IdempotencyHeader: "Idempotency-Key", Pin: pin, ConnectorID: "p:dest",
		Sleep: ft.Sleep, Now: ft.Now,
	}
	if mod != nil {
		mod(&cfg)
	}
	d := delivery.New(cfg)
	t.Cleanup(d.CloseIdleConnections)
	return d, ft
}

func codeOf(err error) string {
	var ce *httpcore.Error
	if errors.As(err, &ce) {
		return ce.Code
	}
	return ""
}

func TestDeliver_StatusTable(t *testing.T) {
	tests := []struct {
		status   int
		accept   []int
		wantCode string // "" = delivered
		requests int
	}{
		{200, nil, "", 1}, {201, nil, "", 1}, {204, nil, "", 1},
		{202, nil, delivery.CodeUnexpected2xx, 1}, {206, nil, delivery.CodeUnexpected2xx, 1},
		{202, []int{202}, "", 1},
		{301, nil, delivery.CodeRedirect, 1}, {308, nil, delivery.CodeRedirect, 1},
		{400, nil, delivery.CodeRejected, 1}, {401, nil, delivery.CodeRejected, 1}, {404, nil, delivery.CodeRejected, 1},
		{409, nil, delivery.CodeRejected, 1}, {501, nil, delivery.CodeRejected, 1},
		// transient: retried to the limit (5 retries = 6 requests), then retries_exhausted
		{408, nil, delivery.CodeRetriesExhausted, 6}, {425, nil, delivery.CodeRetriesExhausted, 6},
		{429, nil, delivery.CodeRetriesExhausted, 6}, {500, nil, delivery.CodeRetriesExhausted, 6},
		{502, nil, delivery.CodeRetriesExhausted, 6}, {503, nil, delivery.CodeRetriesExhausted, 6},
		{504, nil, delivery.CodeRetriesExhausted, 6},
	}
	for _, tc := range tests {
		sc := &script{handler: func(_ int, w http.ResponseWriter, _ *http.Request) {
			if tc.status >= 300 && tc.status < 400 {
				w.Header().Set("Location", "/elsewhere")
			}
			w.WriteHeader(tc.status)
		}}
		srv := httptest.NewServer(sc)
		d, _ := newDeliverer(t, srv, func(c *delivery.Config) { c.AcceptStatus = tc.accept })
		err := d.Deliver(context.Background(), srv.URL+"/x", http.Header{}, []byte("p"), "k")
		srv.Close()
		if codeOf(err) != tc.wantCode {
			t.Errorf("status %d accept %v: got %v, want code %q", tc.status, tc.accept, err, tc.wantCode)
		}
		if sc.count() != tc.requests {
			t.Errorf("status %d: %d requests, want %d", tc.status, sc.count(), tc.requests)
		}
	}
}

func TestDeliver_RetriesThenSucceedsWithTheSameKey(t *testing.T) {
	sc := &script{handler: func(n int, w http.ResponseWriter, _ *http.Request) {
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}}
	srv := httptest.NewServer(sc)
	defer srv.Close()
	d, ft := newDeliverer(t, srv, nil)
	if err := d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "p:dest:abc"); err != nil {
		t.Fatal(err)
	}
	if sc.count() != 3 || len(ft.sleeps) != 2 {
		t.Fatalf("%d requests, %d sleeps", sc.count(), len(ft.sleeps))
	}
	for _, k := range sc.keys {
		if k != "p:dest:abc" {
			t.Fatalf("idempotency keys across retries: %v", sc.keys)
		}
	}
	if st := d.Stats(); st.Retries != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestDeliver_RetryAfter(t *testing.T) {
	for name, header := range map[string]func(now time.Time) string{
		"seconds": func(time.Time) string { return "7" },
		"date":    func(now time.Time) string { return now.Add(7 * time.Second).UTC().Format(http.TimeFormat) },
	} {
		t.Run(name, func(t *testing.T) {
			var hv string
			sc := &script{handler: func(n int, w http.ResponseWriter, _ *http.Request) {
				if n == 1 {
					w.Header().Set("Retry-After", hv)
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				w.WriteHeader(http.StatusOK)
			}}
			srv := httptest.NewServer(sc)
			defer srv.Close()
			d, ft := newDeliverer(t, srv, nil)
			hv = header(ft.Now())
			if err := d.Deliver(context.Background(), srv.URL, http.Header{}, nil, "k"); err != nil {
				t.Fatal(err)
			}
			if len(ft.sleeps) != 1 || ft.sleeps[0] < 6*time.Second || ft.sleeps[0] > 8*time.Second {
				t.Fatalf("sleeps %v, want about 7s", ft.sleeps)
			}
			if d.Stats().RetryAfterHonored != 1 {
				t.Fatalf("stats %+v", d.Stats())
			}
		})
	}
}

func TestDeliver_RetryAfterBeyondBudgetFailsWithoutSleeping(t *testing.T) {
	sc := &script{handler: func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusServiceUnavailable)
	}}
	srv := httptest.NewServer(sc)
	defer srv.Close()
	d, ft := newDeliverer(t, srv, func(c *delivery.Config) { c.RetryBudget = 10 * time.Second })
	err := d.Deliver(context.Background(), srv.URL, http.Header{}, nil, "k")
	if codeOf(err) != delivery.CodeRetriesExhausted || len(ft.sleeps) != 0 || sc.count() != 1 {
		t.Fatalf("err %v sleeps %v requests %d", err, ft.sleeps, sc.count())
	}
}

func TestDeliver_BudgetBoundsTotalTime(t *testing.T) {
	sc := &script{handler: func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }}
	srv := httptest.NewServer(sc)
	defer srv.Close()
	d, ft := newDeliverer(t, srv, func(c *delivery.Config) {
		c.MaxRetries = 100
		c.RetryBudget = 3 * time.Second
	})
	if err := d.Deliver(context.Background(), srv.URL, http.Header{}, nil, "k"); codeOf(err) != delivery.CodeRetriesExhausted {
		t.Fatalf("got %v", err)
	}
	var total time.Duration
	for _, s := range ft.sleeps {
		total += s
	}
	if total > 3*time.Second {
		t.Fatalf("slept %s, over the 3s budget", total)
	}
}

// A request that was sent and got no answer has an unknown outcome. With the
// idempotency key it is retried with the same key; without it a POST is not
// retried, because a retry could apply the record twice.
func TestDeliver_UnknownOutcome(t *testing.T) {
	hang := make(chan struct{})
	hangSrv := &script{handler: func(_ int, _ http.ResponseWriter, r *http.Request) {
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}}
	srv := httptest.NewServer(hangSrv)
	defer srv.Close()
	defer close(hang)

	t.Run("POST without a key fails at once", func(t *testing.T) {
		before := hangSrv.count()
		d, _ := newDeliverer(t, srv, func(c *delivery.Config) { c.Timeout = 150 * time.Millisecond; c.IdempotencyHeader = "" })
		err := d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "k")
		if codeOf(err) != delivery.CodeUnknownOutcome {
			t.Fatalf("got %v", err)
		}
		if hangSrv.count()-before != 1 {
			t.Fatalf("a POST with an unknown outcome and no key was sent %d times", hangSrv.count()-before)
		}
	})
	t.Run("POST with a key retries with the same key", func(t *testing.T) {
		before := hangSrv.count()
		d, _ := newDeliverer(t, srv, func(c *delivery.Config) { c.Timeout = 150 * time.Millisecond; c.MaxRetries = 2 })
		err := d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "same-key")
		if codeOf(err) != delivery.CodeRetriesExhausted {
			t.Fatalf("got %v", err)
		}
		if n := hangSrv.count() - before; n != 3 {
			t.Fatalf("%d requests, want 3", n)
		}
		for _, k := range hangSrv.keys[before:] {
			if k != "same-key" {
				t.Fatalf("keys %v", hangSrv.keys[before:])
			}
		}
		if d.Stats().UnknownOutcome != 3 {
			t.Fatalf("stats %+v", d.Stats())
		}
	})
	t.Run("PUT is idempotent by method", func(t *testing.T) {
		before := hangSrv.count()
		d, _ := newDeliverer(t, srv, func(c *delivery.Config) {
			c.Timeout = 150 * time.Millisecond
			c.MaxRetries = 1
			c.Method = http.MethodPut
			c.IdempotencyHeader = ""
		})
		if codeOf(d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "k")) != delivery.CodeRetriesExhausted {
			t.Fatal("PUT was not retried")
		}
		if n := hangSrv.count() - before; n != 2 {
			t.Fatalf("%d requests, want 2", n)
		}
		for _, k := range hangSrv.keys[before:] {
			if k != "" {
				t.Fatal("PUT must not carry the idempotency header")
			}
		}
	})
}

// The receiver commits the record and drops the connection before answering.
// The retry carries the same key; a receiver that ignores the key sees a
// duplicate. The test counts it: that is the documented at-least-once case.
func TestDeliver_CommitThenDrop(t *testing.T) {
	var committed []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		committed = append(committed, r.Header.Get("Idempotency-Key"))
		n := len(committed)
		mu.Unlock()
		if n == 1 {
			c, _, _ := w.(http.Hijacker).Hijack()
			_ = c.Close() // committed, answer lost
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	d, _ := newDeliverer(t, srv, nil)
	if err := d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "evt-9"); err != nil {
		t.Fatal(err)
	}
	if len(committed) != 2 || committed[0] != committed[1] || committed[0] != "evt-9" {
		t.Fatalf("committed %v: want two deliveries with the same key", committed)
	}
}

// A failure before the request is written (connection refused) cannot have
// reached the receiver, so it is always safe to retry, key or no key.
func TestDeliver_ConnectFailureIsRetriedEvenWithoutKey(t *testing.T) {
	ln, _ := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	pin, _ := httpcore.NewHostPin("http://"+addr, nil)
	ft := &fakeTime{now: time.Now()}
	d := delivery.New(delivery.Config{Method: http.MethodPost, Timeout: time.Second, MaxRetries: 3, RetryBudget: time.Minute,
		Pin: pin, Sleep: ft.Sleep, Now: ft.Now})
	err := d.Deliver(context.Background(), "http://"+addr+"/", http.Header{}, []byte("p"), "k")
	if codeOf(err) != delivery.CodeRetriesExhausted || len(ft.sleeps) != 3 {
		t.Fatalf("err %v sleeps %v", err, ft.sleeps)
	}
}

func TestDeliver_RedirectsAreNotFollowedByDefault(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/old" {
			http.Redirect(w, r, "/new", http.StatusPermanentRedirect)
			return
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	d, _ := newDeliverer(t, srv, nil)
	if err := d.Deliver(context.Background(), srv.URL+"/old", http.Header{}, []byte("p"), "k"); codeOf(err) != delivery.CodeRedirect || hits.Load() != 1 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
	d2, _ := newDeliverer(t, srv, func(c *delivery.Config) { c.FollowRedirects = true })
	hits.Store(0)
	if err := d2.Deliver(context.Background(), srv.URL+"/old", http.Header{}, []byte("p"), "k"); err != nil || hits.Load() != 2 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
}

func TestDeliver_HostPinAndHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer srv.Close()
	d, _ := newDeliverer(t, srv, nil)
	if err := d.Deliver(context.Background(), "http://127.0.0.2:1/x", http.Header{}, nil, "k"); codeOf(err) != delivery.CodeHostChanged {
		t.Fatalf("got %v", err)
	}
	bad := http.Header{"X-A": {"v\r\nInjected: 1"}}
	if err := d.Deliver(context.Background(), srv.URL, bad, nil, "k"); codeOf(err) != httpcore.CodeHeaderInvalid {
		t.Fatalf("got %v", err)
	}
	if d.Stats().HostChanged != 1 {
		t.Fatalf("stats %+v", d.Stats())
	}
}

func TestDeliver_ContextCancelStopsRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer srv.Close()
	pin, _ := httpcore.NewHostPin(srv.URL, nil)
	ctx, cancel := context.WithCancel(context.Background())
	d := delivery.New(delivery.Config{Method: http.MethodPost, Timeout: time.Second, MaxRetries: 5, RetryBudget: time.Minute, Pin: pin,
		Sleep: func(ctx context.Context, _ time.Duration) error { cancel(); return ctx.Err() }})
	if err := d.Deliver(ctx, srv.URL, http.Header{}, nil, "k"); err == nil || codeOf(err) == delivery.CodeRetriesExhausted {
		t.Fatalf("got %v", err)
	}
}

func TestKey(t *testing.T) {
	d := delivery.New(delivery.Config{ConnectorID: "p:c"})
	rec := func(pos, key, after string) opencdc.Record {
		r := opencdc.Record{Position: opencdc.Position(pos), Operation: opencdc.OperationUpdate,
			Payload: opencdc.Change{After: opencdc.RawData(after)}}
		if key != "" {
			r.Key = opencdc.RawData(key)
		}
		return r
	}
	a, a2, b := d.Key(rec("pos-1", "k", "v1")), d.Key(rec("pos-1", "k", "v1")), d.Key(rec("pos-2", "k", "v1"))
	if a != a2 || a == b || a[:4] != "p:c:" || len(a) != len("p:c:")+64 {
		t.Fatalf("position keys: %s %s %s", a, a2, b)
	}
	// An A -> B -> A sequence of updates to one record is three deliveries
	// with three keys: a receiver that honors the key keeps the last one.
	k1, k2, k3 := d.Key(rec("pos-1", "k", "A")), d.Key(rec("pos-2", "k", "B")), d.Key(rec("pos-3", "k", "A"))
	if k1 == k2 || k2 == k3 || k1 == k3 {
		t.Fatalf("revert sequence reuses a key: %s %s %s", k1, k2, k3)
	}
	// A record with no position has no identity to hash: no key at all.
	if d.Key(rec("", "k", "x")) != "" {
		t.Fatal("a record without a position must get no key")
	}
	if d.BatchKey([]opencdc.Record{rec("p1", "", "a"), rec("", "", "b")}) != "" {
		t.Fatal("a batch with a position-less record must get no key")
	}
	b1 := d.BatchKey([]opencdc.Record{rec("p1", "", "a"), rec("p2", "", "b")})
	b2 := d.BatchKey([]opencdc.Record{rec("p1", "", "a"), rec("p2", "", "b")})
	b3 := d.BatchKey([]opencdc.Record{rec("p2", "", "a"), rec("p1", "", "b")})
	if b1 == "" || b1 != b2 || b1 == b3 {
		t.Fatalf("batch keys: %s %s %s", b1, b2, b3)
	}
}

// Without a key (a record with no position) a POST with an unknown outcome is
// not retried, even though the idempotency header is enabled.
func TestDeliver_NoKeyMeansNoUnknownOutcomeRetry(t *testing.T) {
	hang := make(chan struct{})
	sc := &script{handler: func(_ int, _ http.ResponseWriter, r *http.Request) {
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}}
	srv := httptest.NewServer(sc)
	defer srv.Close()
	defer close(hang)
	d, _ := newDeliverer(t, srv, func(c *delivery.Config) { c.Timeout = 150 * time.Millisecond })
	err := d.Deliver(context.Background(), srv.URL, http.Header{}, []byte("p"), "")
	if codeOf(err) != delivery.CodeUnknownOutcome || sc.count() != 1 || sc.keys[0] != "" {
		t.Fatalf("err %v requests %d keys %q", err, sc.count(), sc.keys)
	}
}
