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
	"strings"
	"testing"
)

func FuzzParseIdempotencyKey(f *testing.F) {
	for _, s := range []string{"evt_1", " padded ", "", "a b", strings.Repeat("x", 256), "tab\there", "ünï"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		k, err := ParseIdempotencyKey(s)
		if err != nil {
			return
		}
		if k == "" || len(k) > 255 || k != strings.TrimSpace(k) {
			t.Fatalf("accepted %q as %q", s, k)
		}
		for i := 0; i < len(k); i++ {
			if k[i] < 0x21 || k[i] > 0x7e {
				t.Fatalf("accepted non-visible byte in %q", k)
			}
		}
	})
}

func FuzzSplitBatch(f *testing.F) {
	f.Add("a\nb\n", uint8(0))
	f.Add(`[1,{"a":2}]`, uint8(1))
	f.Add("", uint8(0))
	f.Fuzz(func(t *testing.T, body string, mode uint8) {
		cfg := Options{BatchMode: []string{"ndjson", "json-array", "none"}[int(mode)%3]}
		out, err := (&Source{cfg: cfg}).split([]byte(body))
		if err != nil {
			return
		}
		if len(out) == 0 {
			t.Fatal("success with no records")
		}
		total := 0
		for _, p := range out {
			total += len(p)
		}
		if cfg.BatchMode == "ndjson" && total > len(body) {
			t.Fatalf("payloads longer than the body: %d > %d", total, len(body))
		}
	})
}
