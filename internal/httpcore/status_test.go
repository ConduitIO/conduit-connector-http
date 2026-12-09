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

package httpcore_test

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

func TestClassifyStatus(t *testing.T) {
	tests := []struct {
		code   int
		accept []int
		want   httpcore.Class
	}{
		{200, nil, httpcore.ClassDelivered}, {201, nil, httpcore.ClassDelivered}, {204, nil, httpcore.ClassDelivered},
		{202, nil, httpcore.ClassUnexpected2xx}, {206, nil, httpcore.ClassUnexpected2xx}, {203, nil, httpcore.ClassUnexpected2xx},
		{202, []int{202}, httpcore.ClassDelivered}, {206, []int{202}, httpcore.ClassUnexpected2xx},
		{301, nil, httpcore.ClassRedirect}, {308, []int{308}, httpcore.ClassRedirect}, {304, nil, httpcore.ClassRedirect},
		{408, nil, httpcore.ClassRetry}, {425, nil, httpcore.ClassRetry}, {429, nil, httpcore.ClassRetry},
		{500, nil, httpcore.ClassRetry}, {502, nil, httpcore.ClassRetry}, {503, nil, httpcore.ClassRetry}, {504, nil, httpcore.ClassRetry},
		{400, nil, httpcore.ClassPermanent}, {401, nil, httpcore.ClassPermanent}, {403, nil, httpcore.ClassPermanent},
		{404, nil, httpcore.ClassPermanent}, {409, nil, httpcore.ClassPermanent}, {422, nil, httpcore.ClassPermanent},
		{501, nil, httpcore.ClassPermanent}, {505, nil, httpcore.ClassPermanent},
		{100, nil, httpcore.ClassPermanent}, {0, nil, httpcore.ClassPermanent}, {-1, nil, httpcore.ClassPermanent}, {999, nil, httpcore.ClassPermanent},
	}
	for _, tc := range tests {
		if got := httpcore.ClassifyStatus(tc.code, tc.accept); got != tc.want {
			t.Errorf("%d accept=%v: got %v want %v", tc.code, tc.accept, got, tc.want)
		}
	}
	// Invariants 1 and 3: nothing below 200 or at 3xx and above may be Delivered.
	for code := -5; code < 1000; code++ {
		if httpcore.ClassifyStatus(code, nil) == httpcore.ClassDelivered && code != 200 && code != 201 && code != 204 {
			t.Errorf("%d is Delivered without opt-in", code)
		}
	}
	if err := httpcore.ValidateAcceptStatus([]int{202, 206}); err != nil {
		t.Error(err)
	}
	for _, bad := range [][]int{{404}, {302}, {99}, {300}} {
		if err := httpcore.ValidateAcceptStatus(bad); err == nil {
			t.Errorf("%v must be refused", bad)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"0", 0, true}, {"7", 7 * time.Second, true}, {" 120 ", 120 * time.Second, true},
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{now.Add(-time.Hour).Format(http.TimeFormat), 0, true},
		{"99999999999999999999", time.Duration(math.MaxInt64), true},
		{"", 0, false}, {"-1", 0, false}, {"1.5", 0, false}, {"soon", 0, false}, {"Mon, 99 Foo 2026", 0, false},
	}
	for _, tc := range tests {
		got, ok := httpcore.ParseRetryAfter(tc.in, now)
		if ok != tc.ok || got != tc.want {
			t.Errorf("%q: got %v,%v want %v,%v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func FuzzParseRetryAfter(f *testing.F) {
	for _, s := range []string{"0", "7", "Mon, 02 Jan 2006 15:04:05 GMT", "", "-1", "18446744073709551615"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, ok := httpcore.ParseRetryAfter(s, time.Unix(1_800_000_000, 0))
		if d < 0 || (!ok && d != 0) {
			t.Fatalf("%q: %v %v", s, d, ok)
		}
	})
}

func TestRetryPolicy(t *testing.T) {
	p := httpcore.RetryPolicy{MaxRetries: 3, Budget: 10 * time.Second, BaseDelay: time.Second, MaxDelay: 4 * time.Second}
	var got []time.Duration
	for a := 0; a < 5; a++ {
		d, ok := p.Next(a, 0, 0, false)
		if !ok {
			got = append(got, -1)
			break
		}
		got = append(got, d)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, -1}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v want %v", got, want)
		}
	}
	// Retry-After longer than the backoff wins when it fits the budget...
	if d, ok := p.Next(0, 0, 5*time.Second, true); !ok || d != 5*time.Second {
		t.Fatalf("retry-after: %v %v", d, ok)
	}
	// ...and ends retrying when it does not fit, rather than being cut short.
	if _, ok := p.Next(0, 6*time.Second, 5*time.Second, true); ok {
		t.Fatal("a Retry-After beyond the budget must stop retrying")
	}
	if _, ok := p.Next(0, 0, time.Duration(math.MaxInt64), true); ok {
		t.Fatal("an absurd Retry-After must stop retrying")
	}
	// A shorter Retry-After does not shorten the backoff.
	if d, _ := p.Next(2, 0, time.Millisecond, true); d != 4*time.Second {
		t.Fatalf("got %v", d)
	}
	// Budget spent.
	if _, ok := p.Next(0, 11*time.Second, 0, false); ok {
		t.Fatal("budget exhausted")
	}
	// Jitter scales down only.
	pj := p
	pj.Jitter = func() float64 { return 0.5 }
	if d, _ := pj.Next(1, 0, 0, false); d != time.Second {
		t.Fatalf("jitter: %v", d)
	}
	// Defaults apply to zero fields.
	if d, ok := (httpcore.RetryPolicy{MaxRetries: 1, Budget: time.Minute}).Next(0, 0, 0, false); !ok || d != 200*time.Millisecond {
		t.Fatalf("defaults: %v %v", d, ok)
	}
	if _, ok := (httpcore.RetryPolicy{}).Next(0, 0, 0, false); ok {
		t.Fatal("zero policy never retries")
	}
}

func TestValidateHeader(t *testing.T) {
	ok := [][2]string{{"Idempotency-Key", "p:abc123"}, {"X-A", "a\tb"}, {"X-Empty", ""}, {"X_Under", "v"}}
	for _, c := range ok {
		if err := httpcore.ValidateHeader(c[0], c[1]); err != nil {
			t.Errorf("%q: %v", c, err)
		}
	}
	bad := [][2]string{{"", "v"}, {"X A", "v"}, {"X:A", "v"}, {"X-A", "a\r\nInjected: 1"}, {"X-A", "a\nb"}, {"X-A", "a\x00b"}, {"X-A", "a\x7fb"}, {"X\n", "v"}}
	for _, c := range bad {
		err := httpcore.ValidateHeader(c[0], c[1])
		var ce *httpcore.Error
		if err == nil || !asErr(err, &ce) || ce.Code != httpcore.CodeHeaderInvalid {
			t.Errorf("%q: want header_invalid, got %v", c, err)
		}
	}
}

func FuzzValidateHeader(f *testing.F) {
	f.Add("X-A", "v")
	f.Add("X-A", "a\r\nb")
	f.Fuzz(func(t *testing.T, name, value string) {
		if httpcore.ValidateHeader(name, value) != nil {
			return
		}
		// Whatever passes can be set on a real header and written without a line break.
		h := http.Header{}
		h.Set(name, value)
		for _, c := range []byte(h.Get(name)) {
			if c == '\r' || c == '\n' || c == 0 {
				t.Fatalf("accepted %q=%q", name, value)
			}
		}
	})
}
