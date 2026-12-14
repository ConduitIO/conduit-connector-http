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
	"encoding/json"
	"errors"
	"regexp"
	"testing"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
)

// The bodies below were returned by Splunk Enterprise 10.6.2.5
// (splunk/splunk:10.6.2) on 2026-12-14; the PR that added this preset carries
// the probe commands and full output.
func TestSplunkClassify(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		n         int
		kind      Kind
		failedIdx int
		ticket    string
	}{
		{"success with ack id", 200, `{"text":"Success","code":0,"ackId":0}`, 3, KindAccepted, 0, "0"},
		{"success without ack id (token without useACK)", 200, `{"text":"Success","code":0}`, 1, KindAccepted, 0, ""},
		{"blank event in the middle", 400, `{"text":"Event field cannot be blank","code":13,"invalid-event-number":1,"ackId":1}`, 3, KindRecordRejected, 1, "1"},
		{"blank event first, no ack id", 400, `{"text":"Event field cannot be blank","code":13,"invalid-event-number":0}`, 3, KindRecordRejected, 0, ""},
		{"invalid data format", 400, `{"text":"Invalid data format","code":6,"invalid-event-number":2,"ackId":3}`, 4, KindRecordRejected, 2, "3"},
		{"event field required", 400, `{"text":"Event field is required","code":12,"invalid-event-number":1,"ackId":13}`, 3, KindRecordRejected, 1, "13"},
		{"indexed fields", 400, `{"text":"Error in handling indexed fields","code":15,"invalid-event-number":2,"ackId":4}`, 4, KindRecordRejected, 2, "4"},
		// Code 7 reports the 3rd event (index 2) as 3: never trusted.
		{"incorrect index with a 1-based number", 400, `{"text":"Incorrect index","code":7,"invalid-event-number":3,"ackId":5}`, 4, KindConfigRejected, 0, "5"},
		{"incorrect index first", 400, `{"text":"Incorrect index","code":7,"invalid-event-number":1}`, 1, KindConfigRejected, 0, ""},
		{"token required", 401, `{"text":"Token is required","code":2}`, 1, KindConfigRejected, 0, ""},
		{"invalid authorization", 401, `{"text":"Invalid authorization","code":3}`, 1, KindConfigRejected, 0, ""},
		{"invalid token", 403, `{"text":"Invalid token","code":4}`, 1, KindConfigRejected, 0, ""},
		{"token disabled", 403, `{"text":"Token disabled","code":1}`, 1, KindConfigRejected, 0, ""},
		{"channel missing", 400, `{"text":"Data channel is missing","code":10}`, 1, KindConfigRejected, 0, ""},
		{"invalid channel", 400, `{"text":"Invalid data channel","code":11}`, 1, KindConfigRejected, 0, ""},
		{"ack disabled", 400, `{"text":"ACK is disabled","code":14}`, 1, KindConfigRejected, 0, ""},
		{"query string auth", 400, `{"text":"Query string authorization is not enabled","code":16}`, 1, KindConfigRejected, 0, ""},
		{"no data", 400, `{"text":"No data","code":5}`, 1, KindUnattributable, 0, ""},
		{"event code without a number", 400, `{"text":"Invalid data format","code":6}`, 2, KindUnattributable, 0, ""},
		{"server busy", 503, `{"text":"Server is busy","code":9}`, 1, KindRetry, 0, ""},
		{"internal error", 500, `{"text":"Internal server error","code":8}`, 1, KindRetry, 0, ""},
		{"queues full", 503, `{"text":"HEC is unhealthy, queues are full","code":18}`, 1, KindRetry, 0, ""},
		{"429 without a body", 429, ``, 1, KindRetry, 0, ""},
		{"502 from a proxy", 502, `<html>bad gateway</html>`, 1, KindRetry, 0, ""},
		{"200 from something else", 200, `<html>ok</html>`, 1, KindUnattributable, 0, ""},
		{"200 json without a code", 200, `{"ok":true}`, 1, KindUnattributable, 0, ""},
		{"200 with a non-zero code", 200, `{"text":"HEC is healthy","code":17}`, 1, KindUnattributable, 0, ""},
		{"404 from the wrong path", 404, `{"text":"The requested URL was not found on this server.","code":404}`, 1, KindUnattributable, 0, ""},
		{"unknown code", 400, `{"text":"something new","code":42}`, 1, KindUnattributable, 0, ""},
	}
	s := mustSplunk(t, SplunkAckIndexer)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := s.Classify(tc.status, []byte(tc.body), tc.n)
			if v.Kind != tc.kind {
				t.Fatalf("kind = %v, want %v (verdict %+v)", v.Kind, tc.kind, v)
			}
			if tc.kind == KindRecordRejected && v.FailedIndex != tc.failedIdx {
				t.Fatalf("failed index = %d, want %d", v.FailedIndex, tc.failedIdx)
			}
			if v.Ticket != tc.ticket || v.HasTicket != (tc.ticket != "") {
				t.Fatalf("ticket = %q/%v, want %q", v.Ticket, v.HasTicket, tc.ticket)
			}
		})
	}
}

func mustSplunk(t *testing.T, ack string) *Splunk {
	t.Helper()
	s, err := NewSplunk(SplunkConfig{BaseURL: "http://hec.invalid:8088", Token: "tok", Ack: ack, Index: "main"})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSplunkAckClass(t *testing.T) {
	if c := mustSplunk(t, SplunkAckIndexer).AckClass(); c != AckAsync {
		t.Fatalf("indexer: %v", c)
	}
	if c := mustSplunk(t, SplunkAckAccepted).AckClass(); c != AckAccepted {
		t.Fatalf("accepted: %v", c)
	}
	if _, err := NewSplunk(SplunkConfig{BaseURL: "http://x", Token: "t", Ack: ""}); err == nil {
		t.Fatal("an empty ack mode must be refused, never read as accepted")
	}
}

func TestSplunkEncode(t *testing.T) {
	s := mustSplunk(t, SplunkAckIndexer)
	cases := []struct {
		name    string
		payload opencdc.Data
		event   string // JSON of the expected event value; "" means refused
	}{
		{"json object", opencdc.RawData(`{"a":1,"b":"<x>"}`), `{"a":1,"b":"<x>"}`},
		{"json string", opencdc.RawData(`"hello"`), `"hello"`},
		{"structured", opencdc.StructuredData{"k": "v"}, `{"k":"v"}`},
		{"text", opencdc.RawData("plain <text> & more\nline"), `"plain <text> & more\nline"`},
		{"text that looks like two objects", opencdc.RawData(`{"a":1}{"event":"x"}`), `"{\"a\":1}{\"event\":\"x\"}"`},
		{"binary", opencdc.RawData([]byte{0xff, 0xfe, 0x00}), ""},
		{"empty", opencdc.RawData(nil), ""},
		{"nil", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := s.Encode(opencdc.Record{Operation: opencdc.OperationCreate, Payload: opencdc.Change{After: tc.payload}})
			if tc.event == "" {
				var herr *httpcore.Error
				if !errors.As(err, &herr) || herr.Code != CodeRecordUnsupported {
					t.Fatalf("want %s, got %v (%s)", CodeRecordUnsupported, err, out)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var env map[string]json.RawMessage
			if err := json.Unmarshal(out, &env); err != nil {
				t.Fatalf("not one JSON object: %s", out)
			}
			// HEC drops an object without "event" under a 200: it must
			// always be there and never be null.
			ev, ok := env["event"]
			if !ok || string(ev) == "null" {
				t.Fatalf("no event: %s", out)
			}
			if string(ev) != tc.event {
				t.Fatalf("event = %s, want %s", ev, tc.event)
			}
			if string(env["index"]) != `"main"` {
				t.Fatalf("index = %s", env["index"])
			}
		})
	}
}

func TestSplunkChannelIsAGUID(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, b := mustSplunk(t, SplunkAckIndexer).Channel(), mustSplunk(t, SplunkAckIndexer).Channel()
	if !re.MatchString(a) || a == b {
		t.Fatalf("channels %q %q", a, b)
	}
}
