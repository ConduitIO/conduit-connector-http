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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
)

// fakeHEC is a scripted HEC. event decides the answer to the k-th event
// request (0-based) carrying the given event values; ack decides whether an ack
// id is true at the time of the poll.
type fakeHEC struct {
	t     *testing.T
	mu    sync.Mutex
	event func(k int, events []string) (int, string)
	ack   func(id uint64) bool
	// pollStatus, when set, answers every poll with this status and body.
	pollStatus int
	pollBody   string

	requests [][]string // event values of every event request
	polls    int
}

func (f *fakeHEC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Splunk tok" || r.Header.Get("X-Splunk-Request-Channel") == "" {
		f.t.Errorf("request without token or channel: %v", r.Header)
	}
	body, _ := io.ReadAll(r.Body)
	switch r.URL.Path {
	case "/services/collector/event":
		var evs []string
		sc := bufio.NewScanner(bytes.NewReader(body))
		sc.Buffer(nil, 4<<20)
		for sc.Scan() {
			var e struct {
				Event json.RawMessage `json:"event"`
			}
			if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
				f.t.Errorf("bad event line %q: %v", sc.Text(), err)
			}
			evs = append(evs, string(e.Event))
		}
		k := len(f.requests)
		f.requests = append(f.requests, evs)
		status, resp := f.event(k, evs)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, resp)
	case "/services/collector/ack":
		f.polls++
		if f.pollStatus != 0 {
			w.WriteHeader(f.pollStatus)
			_, _ = io.WriteString(w, f.pollBody)
			return
		}
		var req struct {
			Acks []uint64 `json:"acks"`
		}
		_ = json.Unmarshal(body, &req)
		out := map[string]bool{}
		for _, id := range req.Acks {
			out[strconv.FormatUint(id, 10)] = f.ack != nil && f.ack(id)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"acks": out})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeHEC) snapshot() ([][]string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]string(nil), f.requests...), f.polls
}

func newFake(t *testing.T, event func(k int, events []string) (int, string), ack func(uint64) bool) (*fakeHEC, string) {
	f := &fakeHEC{t: t, event: event, ack: ack}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv.URL
}

func newTestWriter(t *testing.T, url, ackMode string) *Writer {
	t.Helper()
	s, err := NewSplunk(SplunkConfig{BaseURL: url, Token: "tok", Ack: ackMode})
	if err != nil {
		t.Fatal(err)
	}
	return NewWriter(WriterConfig{
		Preset: s, Client: httpcore.NewClient(httpcore.ClientConfig{Timeout: 5 * time.Second}),
		Retry:      httpcore.RetryPolicy{MaxRetries: 3, Budget: 5 * time.Second, Jitter: func() float64 { return 0 }},
		AckTimeout: 150 * time.Millisecond, PollInterval: 10 * time.Millisecond, MaxResends: 1,
	})
}

func records(n int) []opencdc.Record {
	out := make([]opencdc.Record, n)
	for i := range out {
		out[i] = opencdc.Record{
			Position:  opencdc.Position(fmt.Sprintf("p%d", i)),
			Operation: opencdc.OperationCreate,
			Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf(`{"n":%d}`, i))},
		}
	}
	return out
}

func ev(i int) string { return fmt.Sprintf(`{"n":%d}`, i) }

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	var herr *httpcore.Error
	if !errors.As(err, &herr) || herr.Code != code {
		t.Fatalf("want error %s, got %v", code, err)
	}
}

// success answers every event request with code 0 and a fresh ack id.
func success() func(int, []string) (int, string) {
	return func(k int, _ []string) (int, string) {
		return 200, fmt.Sprintf(`{"text":"Success","code":0,"ackId":%d}`, k)
	}
}

func TestWriter_AsyncConfirmedWritesAll(t *testing.T) {
	f, url := newFake(t, success(), func(uint64) bool { return true })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(5))
	if err != nil || n != 5 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	reqs, polls := f.snapshot()
	if len(reqs) != 1 || len(reqs[0]) != 5 || polls == 0 {
		t.Fatalf("requests %v polls %d", reqs, polls)
	}
}

// Invariant 1: a 200 with an ack id is not written until the id reports true.
func TestWriter_AsyncIsNotWrittenBeforeConfirmation(t *testing.T) {
	f, url := newFake(t, success(), func(uint64) bool { return false })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(3))
	if n != 0 {
		t.Fatalf("n=%d: records counted written without a confirmed ack id", n)
	}
	wantCode(t, err, CodeAckTimeout)
	reqs, _ := f.snapshot()
	if len(reqs) != 2 {
		t.Fatalf("want the original and one resend after the ack timeout, got %d requests", len(reqs))
	}
}

// The ack id turns true only for the resend: the records are written then.
func TestWriter_AckTimeoutResendsThenConfirms(t *testing.T) {
	f, url := newFake(t, success(), func(id uint64) bool { return id == 1 })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(3))
	if err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if reqs, _ := f.snapshot(); len(reqs) != 2 {
		t.Fatalf("requests %d", len(reqs))
	}
}

func TestWriter_AsyncWithoutTicketStops(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) { return 200, `{"text":"Success","code":0}` }, nil)
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(3))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeConfigRejected)
}

func TestWriter_AcceptedModeCountsTheSuccessResponse(t *testing.T) {
	f, url := newFake(t, func(int, []string) (int, string) { return 200, `{"text":"Success","code":0}` }, nil)
	n, err := newTestWriter(t, url, SplunkAckAccepted).Write(context.Background(), records(3))
	if err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if _, polls := f.snapshot(); polls != 0 {
		t.Fatalf("accepted mode polled %d times", polls)
	}
}

// P9: event 2 is refused; the 400 carries an ack id that reports true, so
// events 0 and 1 are written and event 2 fails with record_rejected.
func TestWriter_PartialFailureWithConfirmedTicket(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) {
		return 400, `{"text":"Event field cannot be blank","code":13,"invalid-event-number":2,"ackId":7}`
	}, func(id uint64) bool { return id == 7 })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(4))
	if n != 2 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeRecordRejected)
}

// Without an ack id the events before the refused one cannot be confirmed:
// they are sent again, alone, and only then counted.
func TestWriter_PartialFailureWithoutTicketResendsThePrefix(t *testing.T) {
	f, url := newFake(t, func(k int, _ []string) (int, string) {
		if k == 0 {
			return 400, `{"text":"Event field cannot be blank","code":13,"invalid-event-number":2}`
		}
		return 200, `{"text":"Success","code":0}`
	}, nil)
	n, err := newTestWriter(t, url, SplunkAckAccepted).Write(context.Background(), records(4))
	if n != 2 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeRecordRejected)
	reqs, _ := f.snapshot()
	if len(reqs) != 2 || fmt.Sprint(reqs[1]) != fmt.Sprint([]string{ev(0), ev(1)}) {
		t.Fatalf("resend carried %v", reqs)
	}
}

// The ack id of a partial failure never turns true: the prefix is resent and
// confirmed on its own.
func TestWriter_PartialFailureTicketNeverTrueResendsThePrefix(t *testing.T) {
	f, url := newFake(t, func(k int, _ []string) (int, string) {
		if k == 0 {
			return 400, `{"text":"Invalid data format","code":6,"invalid-event-number":1,"ackId":0}`
		}
		return 200, `{"text":"Success","code":0,"ackId":1}`
	}, func(id uint64) bool { return id == 1 })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(3))
	if n != 1 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeRecordRejected)
	if reqs, _ := f.snapshot(); len(reqs) != 2 || len(reqs[1]) != 1 {
		t.Fatalf("requests %v", reqs)
	}
}

// Code 7 carries a 1-based invalid-event-number. Trusting it would count the
// refused event as written; it stops the destination instead.
func TestWriter_IncorrectIndexStops(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) {
		return 400, `{"text":"Incorrect index","code":7,"invalid-event-number":3,"ackId":5}`
	}, func(uint64) bool { return true })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(4))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeConfigRejected)
}

func TestWriter_FailedIndexOutOfRangeIsUnattributable(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) {
		return 400, `{"text":"Invalid data format","code":6,"invalid-event-number":9,"ackId":0}`
	}, func(uint64) bool { return true })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(3))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeResponseUnattributable)
}

func TestWriter_UnattributableResponse(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) { return 200, `<html>proxy says ok</html>` }, nil)
	for _, mode := range []string{SplunkAckIndexer, SplunkAckAccepted} {
		n, err := newTestWriter(t, url, mode).Write(context.Background(), records(2))
		if n != 0 {
			t.Fatalf("%s: n=%d", mode, n)
		}
		wantCode(t, err, CodeResponseUnattributable)
	}
}

func TestWriter_ConfigRejectedIsNotRetried(t *testing.T) {
	f, url := newFake(t, func(int, []string) (int, string) { return 403, `{"text":"Invalid token","code":4}` }, nil)
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeConfigRejected)
	if reqs, _ := f.snapshot(); len(reqs) != 1 {
		t.Fatalf("requests %d", len(reqs))
	}
}

func TestWriter_TransientIsRetried(t *testing.T) {
	f, url := newFake(t, func(k int, _ []string) (int, string) {
		if k < 2 {
			return 503, `{"text":"Server is busy","code":9}`
		}
		return 200, `{"text":"Success","code":0,"ackId":0}`
	}, func(uint64) bool { return true })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if reqs, _ := f.snapshot(); len(reqs) != 3 {
		t.Fatalf("requests %d", len(reqs))
	}
}

func TestWriter_TransientExhausted(t *testing.T) {
	_, url := newFake(t, func(int, []string) (int, string) { return 503, `{"text":"Server is busy","code":9}` }, nil)
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeRetriesExhausted)
}

// 2500 records go out as 1000, 1000, 500. The second request is never
// confirmed: only the first 1000 are written, though the third was confirmed.
func TestWriter_ChunksAndThePrefix(t *testing.T) {
	f, url := newFake(t, success(), func(id uint64) bool { return id == 0 || id == 2 })
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2500))
	if n != 1000 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeAckTimeout)
	reqs, _ := f.snapshot()
	if len(reqs) < 3 || len(reqs[0]) != 1000 || len(reqs[1]) != 1000 || len(reqs[2]) != 500 {
		t.Fatalf("chunk sizes wrong: %d requests", len(reqs))
	}
}

// A record that cannot be encoded fails itself; the records before it are
// sent and confirmed.
func TestWriter_UnencodableRecordFailsThatRecord(t *testing.T) {
	f, url := newFake(t, success(), func(uint64) bool { return true })
	recs := records(4)
	recs[2].Operation, recs[2].Payload.After = opencdc.OperationDelete, nil
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), recs)
	if n != 2 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeRecordUnsupported)
	if reqs, _ := f.snapshot(); len(reqs) != 1 || len(reqs[0]) != 2 {
		t.Fatalf("requests %v", reqs)
	}
}

func TestWriter_PollRefusedStops(t *testing.T) {
	f, url := newFake(t, success(), nil)
	f.pollStatus, f.pollBody = 400, `{"text":"ACK is disabled","code":14}`
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeConfigRejected)
}

// A poll that fails (lost response, 5xx) is "unknown", never "true".
func TestWriter_FailingPollIsNotConfirmation(t *testing.T) {
	f, url := newFake(t, success(), nil)
	f.pollStatus, f.pollBody = 500, `oops`
	n, err := newTestWriter(t, url, SplunkAckIndexer).Write(context.Background(), records(2))
	if n != 0 {
		t.Fatalf("n=%d", n)
	}
	wantCode(t, err, CodeAckTimeout)
}

func TestWriter_CanceledWhileWaiting(t *testing.T) {
	_, url := newFake(t, success(), func(uint64) bool { return false })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	w := newTestWriter(t, url, SplunkAckIndexer)
	w.cfg.AckTimeout = time.Minute
	n, err := w.Write(ctx, records(2))
	if n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestSplunkCheck(t *testing.T) {
	cases := []struct {
		name       string
		mode       string
		ackStatus  int
		ackBody    string
		wantCode   string
		wantNilErr bool
	}{
		{"indexer, ack enabled", SplunkAckIndexer, 200, `{"acks":{"0":false}}`, "", true},
		{"indexer, ack disabled", SplunkAckIndexer, 400, `{"text":"ACK is disabled","code":14}`, CodeConfigRejected, false},
		{"indexer, bad token", SplunkAckIndexer, 403, `{"text":"Invalid token","code":4}`, CodeConfigRejected, false},
		{"accepted does not need ack", SplunkAckAccepted, 400, `{"text":"ACK is disabled","code":14}`, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/services/collector/health":
					_, _ = io.WriteString(w, `{"text":"HEC is healthy","code":17}`)
				case "/services/collector/ack":
					w.WriteHeader(tc.ackStatus)
					_, _ = io.WriteString(w, tc.ackBody)
				}
			}))
			defer srv.Close()
			s, _ := NewSplunk(SplunkConfig{BaseURL: srv.URL, Token: "tok", Ack: tc.mode})
			err := s.Check(context.Background(), srv.Client())
			if tc.wantNilErr {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			wantCode(t, err, tc.wantCode)
		})
	}
}
