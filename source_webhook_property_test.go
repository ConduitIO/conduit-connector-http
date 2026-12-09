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
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// TestWebhookProperty_AckBeforeTwoXX: for any mix of requests (single and
// batched), any subset of records the pipeline acks, in any order, a request
// is answered 2xx exactly when every one of its records was acked; every other
// request is answered 503 once the source is torn down. Capacity is back to
// zero afterwards.
func TestWebhookProperty_AckBeforeTwoXX(t *testing.T) { //nolint:gocyclo // one property, many assertions
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(1, 6).Draw(rt, "requests")
		sizes := rapid.SliceOfN(rapid.IntRange(1, 3), n, n).Draw(rt, "sizes")
		h := newHarnessQuiet(rt, map[string]string{"batchMode": "ndjson", "ackTimeout": "9s", "shutdownGrace": "30s", "maxPending": "64"})
		defer func() { h.cancel(); _ = h.src.Teardown(context.Background()) }()

		chans := make([]<-chan result, n)
		total := 0
		for i := 0; i < n; i++ {
			var lines []string
			for j := 0; j < sizes[i]; j++ {
				lines = append(lines, fmt.Sprintf("r%d.%d", i, j))
			}
			chans[i] = h.post(strings.Join(lines, "\n"), nil)
			total += sizes[i]
		}
		recs := map[string]opencdc.Record{}
		for k := 0; k < total; k++ {
			rec, ok := h.read(5 * time.Second)
			if !ok {
				rt.Fatalf("record %d of %d never became available", k, total)
			}
			recs[string(rec.Payload.After.Bytes())] = rec
		}

		// Pick the records to ack, in a random order.
		var names []string
		for i := 0; i < n; i++ {
			for j := 0; j < sizes[i]; j++ {
				names = append(names, fmt.Sprintf("r%d.%d", i, j))
			}
		}
		order := rapid.Permutation(names).Draw(rt, "order")
		keep := rapid.IntRange(0, len(order)).Draw(rt, "acked")
		acked := map[string]bool{}
		for _, name := range order[:keep] {
			if err := h.src.Ack(context.Background(), recs[name].Position); err != nil {
				rt.Fatalf("ack: %v", err)
			}
			acked[name] = true
		}

		complete := func(i int) bool {
			for j := 0; j < sizes[i]; j++ {
				if !acked[fmt.Sprintf("r%d.%d", i, j)] {
					return false
				}
			}
			return true
		}
		// Fully acked requests are answered 2xx without any help.
		for i := 0; i < n; i++ {
			if complete(i) {
				if r := expectRT(rt, chans[i], 3*time.Second); !is2xx(r) {
					rt.Fatalf("request %d has all %d records acked but got %+v", i, sizes[i], r)
				}
			}
		}
		// Tear down: everything else is answered 503, never 2xx.
		_ = h.src.Teardown(context.Background())
		for i := 0; i < n; i++ {
			if complete(i) {
				continue
			}
			r := expectRT(rt, chans[i], 5*time.Second)
			if r.err != nil || r.status != http.StatusServiceUnavailable {
				rt.Fatalf("request %d has unacked records but got %+v", i, r)
			}
		}
		pr, pb := h.inner.webhook.Pending()
		pos, keys := h.inner.webhook.LedgerSizes()
		if pr != 0 || pb != 0 || pos != 0 || keys != 0 {
			rt.Fatalf("ledger not empty after teardown: %d records %d bytes %d positions %d keys", pr, pb, pos, keys)
		}
	})
}

func expectRT(rt *rapid.T, ch <-chan result, d time.Duration) result {
	select {
	case r := <-ch:
		return r
	case <-time.After(d):
		rt.Fatalf("no response within %s", d)
		return result{}
	}
}

// newHarnessQuiet is newHarness for a *rapid.T (no testing.T cleanup).
func newHarnessQuiet(rt *rapid.T, over map[string]string) *whHarness {
	ctx, cancel := context.WithCancel(context.Background())
	inner, src, err := parseWebhook(ctx, newWebhookConfig(over))
	if err != nil {
		rt.Fatalf("configure: %v", err)
	}
	if err := src.Open(ctx, nil); err != nil {
		rt.Fatalf("open: %v", err)
	}
	return &whHarness{t: &testing.T{}, inner: inner, src: src, ctx: ctx, cancel: cancel, url: "http://" + inner.webhook.Addr()}
}

// TestWebhook_UnackedRequestNeverGetsTwoXX_RecordedSequence replays, as a plain
// test, the sequence a rapid run once recorded as a failure: requests of 1, 1
// and 2 records; acks for r2.1, r1.0 and r2.0 in that order; r0.0 never acked.
// The failure file came from running the property against a deliberately broken
// build (the mutant that answers 2xx on enqueue, which the headline test, the
// SIGKILL test and this property are all required to catch). It does not
// reproduce on the real code; this keeps the exact sequence under test.
func TestWebhook_UnackedRequestNeverGetsTwoXX_RecordedSequence(t *testing.T) {
	h := newHarness(t, map[string]string{"batchMode": "ndjson", "ackTimeout": "9s", "shutdownGrace": "30s", "maxPending": "64"})
	chans := []<-chan result{h.post("r0.0", nil), h.post("r1.0", nil), h.post("r2.0\nr2.1", nil)}
	recs := map[string]opencdc.Record{}
	for i := 0; i < 4; i++ {
		rec := h.mustRead()
		recs[string(rec.Payload.After.Bytes())] = rec
	}
	for _, name := range []string{"r2.1", "r1.0", "r2.0"} {
		h.ack(recs[name])
	}
	for _, i := range []int{1, 2} {
		if r := expect(t, chans[i], 3*time.Second); !is2xx(r) {
			t.Fatalf("request %d fully acked but got %+v", i, r)
		}
	}
	if r, p := pending(chans[0], 300*time.Millisecond); !p {
		t.Fatalf("request 0 has an unacked record but got %+v", r)
	}
	_ = h.src.Teardown(context.Background())
	if r := expect(t, chans[0], 3*time.Second); r.status != http.StatusServiceUnavailable {
		t.Fatalf("request 0 after teardown got %+v, want 503", r)
	}
}
