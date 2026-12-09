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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// openDestination configures and opens a Destination for url with cfg on top.
func openDestination(t *testing.T, url string, cfg map[string]string) *Destination {
	t.Helper()
	all := map[string]string{"url": url, "validateConnection": "false"}
	for k, v := range cfg {
		all[k] = v
	}
	ctx := context.Background()
	dest := &Destination{}
	if err := sdk.Util.ParseConfig(ctx, all, dest.Config(), Connector.NewSpecification().DestinationParams); err != nil {
		t.Fatalf("configure: %v", err)
	}
	if err := dest.Open(ctx); err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = dest.Teardown(ctx) })
	return dest
}

func configureErr(url string, cfg map[string]string) error {
	all := map[string]string{"url": url, "validateConnection": "false"}
	for k, v := range cfg {
		all[k] = v
	}
	d := &Destination{}
	return sdk.Util.ParseConfig(context.Background(), all, d.Config(), Connector.NewSpecification().DestinationParams)
}

func rec(pos, body string) opencdc.Record {
	return opencdc.Record{
		Position:  opencdc.Position(pos),
		Operation: opencdc.OperationCreate,
		Key:       opencdc.RawData("k-" + pos),
		Payload:   opencdc.Change{After: opencdc.RawData(body)},
	}
}

func statusServer(status int) (*httptest.Server, *atomic.Int64) {
	var n atomic.Int64
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if status >= 300 && status < 400 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
	})), &n
}

func destCode(err error) string {
	var ce *httpcore.Error
	if errors.As(err, &ce) {
		return ce.Code
	}
	return ""
}

func TestDestination_Unexpected2xxIsNotDelivered(t *testing.T) {
	srv, n := statusServer(http.StatusAccepted)
	defer srv.Close()
	d := openDestination(t, srv.URL, nil)
	count, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
	if destCode(err) != CodeDestUnexpected2xx || count != 0 || n.Load() != 1 {
		t.Fatalf("202: count %d err %v requests %d", count, err, n.Load())
	}
	// Opt in per pipeline.
	d2 := openDestination(t, srv.URL, map[string]string{"acceptStatus": "202"})
	if count, err := d2.Write(context.Background(), []opencdc.Record{rec("1", "a")}); err != nil || count != 1 {
		t.Fatalf("acceptStatus 202: %d %v", count, err)
	}
}

func TestDestination_RedirectIsNotDelivered(t *testing.T) {
	srv, n := statusServer(http.StatusMovedPermanently)
	defer srv.Close()
	d := openDestination(t, srv.URL, nil)
	_, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
	if destCode(err) != CodeDestRedirect || n.Load() != 1 {
		t.Fatalf("err %v requests %d", err, n.Load())
	}
}

func TestDestination_PermanentRefusalIsNotRetried(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409, 422} {
		srv, n := statusServer(status)
		d := openDestination(t, srv.URL, nil)
		_, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
		srv.Close()
		if destCode(err) != CodeDestRejected || n.Load() != 1 {
			t.Fatalf("%d: err %v requests %d", status, err, n.Load())
		}
	}
}

func TestDestination_TransientIsRetriedThenExhausted(t *testing.T) {
	srv, n := statusServer(http.StatusServiceUnavailable)
	defer srv.Close()
	d := openDestination(t, srv.URL, map[string]string{"maxRetries": "2"})
	_, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
	if destCode(err) != CodeDestRetriesExhausted || n.Load() != 3 {
		t.Fatalf("err %v requests %d", err, n.Load())
	}
	// maxRetries 0 turns retries off.
	n.Store(0)
	d0 := openDestination(t, srv.URL, map[string]string{"maxRetries": "0"})
	if _, err := d0.Write(context.Background(), []opencdc.Record{rec("1", "a")}); destCode(err) != CodeDestRetriesExhausted || n.Load() != 1 {
		t.Fatalf("err %v requests %d", err, n.Load())
	}
}

func TestDestination_PrefixContract(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 3 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	d := openDestination(t, srv.URL, nil)
	count, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a"), rec("2", "b"), rec("3", "c"), rec("4", "d")})
	if count != 2 || destCode(err) != CodeDestRejected {
		t.Fatalf("count %d err %v: the first two were delivered, the third refused", count, err)
	}
}

func TestDestination_RequestTimeoutOnAHangingReceiver(t *testing.T) {
	hang := make(chan struct{})
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(hang)
	d := openDestination(t, srv.URL, map[string]string{"requestTimeout": "150ms", "maxRetries": "1"})
	start := time.Now()
	_, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
	if destCode(err) != CodeDestRetriesExhausted || n.Load() != 2 || time.Since(start) > 5*time.Second {
		t.Fatalf("err %v requests %d took %s", err, n.Load(), time.Since(start))
	}
}

// A POST that was sent and got no answer, with no idempotency key, is not sent
// again: a retry could apply the record twice.
func TestDestination_UnknownOutcomeIsNotRetriedWithoutKey(t *testing.T) {
	hang := make(chan struct{})
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(hang)
	d := openDestination(t, srv.URL, map[string]string{"requestTimeout": "150ms", "idempotencyKeyEnabled": "false"})
	_, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")})
	if destCode(err) != CodeDestUnknownOutcome || n.Load() != 1 {
		t.Fatalf("err %v requests %d", err, n.Load())
	}
}

// TestDestination_HostPinned: whatever the record says, the request goes to
// the configured scheme, host and port.
func TestDestination_HostPinned(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer srv.Close()
	d := openDestination(t, srv.URL+"/in/{{.Metadata.where}}", nil)
	// The template can vary the path and the query.
	r := rec("1", "a")
	r.Metadata = opencdc.Metadata{"where": "orders?x=1"}
	if _, err := d.Write(context.Background(), []opencdc.Record{r}); err != nil {
		t.Fatal(err)
	}
	// Whatever evaluation produces, delivery to another host, port or scheme is refused.
	for _, target := range []string{"http://127.0.0.2:1/x", "https://" + strings.TrimPrefix(srv.URL, "http://") + "/x", "http://169.254.169.254/latest"} {
		err := d.del.Deliver(context.Background(), target, http.Header{}, []byte("p"), "k")
		if c := destCode(err); c != CodeDestHostChanged && c != httpcore.CodeMetadataEndpoint {
			t.Fatalf("%s: got %v", target, err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("receiver was hit %d times", hits.Load())
	}
}

func TestDestination_RefusesAHostChosenByTheRecordOrTheMetadataEndpoint(t *testing.T) {
	for name, tc := range map[string]struct {
		url  string
		cfg  map[string]string
		code string
	}{
		"templated host":      {"http://{{.Metadata.host}}/x", nil, CodeDestHostTemplated},
		"templated port":      {"http://localhost:{{.Metadata.port}}/x", nil, CodeDestHostTemplated},
		"templated scheme":    {"{{.Metadata.s}}://localhost/x", nil, CodeDestHostTemplated},
		"template eats slash": {"http://localhost{{.Metadata.p}}", nil, CodeDestHostTemplated},
		"metadata ip":         {"http://169.254.169.254/latest", nil, httpcore.CodeMetadataEndpoint},
		"metadata name":       {"http://metadata.google.internal/x", nil, httpcore.CodeMetadataEndpoint},
		"allowHosts miss":     {"http://example.com/x", map[string]string{"allowHosts": "other.example.com"}, httpcore.CodeConfigInvalid},
		"not absolute":        {"/relative", nil, httpcore.CodeConfigInvalid},
	} {
		t.Run(name, func(t *testing.T) {
			err := configureErr(tc.url, tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.code) {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
	if err := configureErr("http://example.com/{{.Metadata.p}}", map[string]string{"allowHosts": "EXAMPLE.com, other.com"}); err != nil {
		t.Fatalf("allowHosts naming the host must pass: %v", err)
	}
}

func TestDestination_ConfigRefusals(t *testing.T) {
	for name, cfg := range map[string]map[string]string{
		"accept 404":          {"acceptStatus": "404"},
		"accept 302":          {"acceptStatus": "302"},
		"timeout zero":        {"requestTimeout": "0s"},
		"negative retries":    {"maxRetries": "-1"},
		"bad idem header":     {"idempotencyHeader": "Bad Header"},
		"header injection":    {"headers": "X-A: b\r\nInjected: 1"},
		"batch with template": {"batchMode": "ndjson"},
	} {
		t.Run(name, func(t *testing.T) {
			url := "http://localhost:1/x"
			if name == "batch with template" {
				url = "http://localhost:1/{{.Key}}"
			}
			if err := configureErr(url, cfg); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestDestination_IdempotencyKeyHeader(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		methods = append(methods, r.Method)
		mu.Unlock()
	}))
	defer srv.Close()
	for _, method := range []string{"POST", "PATCH", "PUT", "DELETE"} {
		d := openDestination(t, srv.URL, map[string]string{"method": method})
		if _, err := d.Write(context.Background(), []opencdc.Record{rec("pos-1", "a"), rec("pos-2", "a")}); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for i, m := range methods {
		hasKey := keys[i] != ""
		if want := m == "POST" || m == "PATCH"; hasKey != want {
			t.Errorf("%s: key %q", m, keys[i])
		}
	}
	// POST: two records, two distinct keys of the form <connector>:<64 hex>.
	if keys[0] == keys[1] || !strings.HasPrefix(keys[0], testConnectorID+":") || len(keys[0]) != len(testConnectorID+":")+64 {
		t.Fatalf("keys %q %q", keys[0], keys[1])
	}
}

func TestDestination_Batch(t *testing.T) {
	var mu sync.Mutex
	var bodies, keys []string
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := new(strings.Builder)
		buf := make([]byte, 512)
		n, _ := r.Body.Read(buf)
		b.Write(buf[:n])
		mu.Lock()
		bodies = append(bodies, b.String())
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		if fail.Load() {
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	records := []opencdc.Record{rec("1", `{"a":1}`), rec("2", `{"a":2}`), rec("3", `{"a":3}`)}

	nd := openDestination(t, srv.URL, map[string]string{"batchMode": "ndjson"})
	if n, err := nd.Write(context.Background(), records); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
	ja := openDestination(t, srv.URL, map[string]string{"batchMode": "json-array"})
	if n, err := ja.Write(context.Background(), records); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
	mu.Lock()
	if len(bodies) != 2 || bodies[0] != "{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n" || bodies[1] != `[{"a":1},{"a":2},{"a":3}]` {
		t.Fatalf("one request per batch expected: %q", bodies)
	}
	if keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("batch keys: %q", keys)
	}
	mu.Unlock()

	// A refusal fails the whole batch: nothing is reported written.
	fail.Store(true)
	if n, err := nd.Write(context.Background(), records); n != 0 || destCode(err) != CodeDestRejected {
		t.Fatalf("n=%d err=%v", n, err)
	}
	// Records that cannot go in a body are refused before anything is sent.
	before := len(bodies)
	fail.Store(false)
	for name, bad := range map[string]opencdc.Record{
		"delete":     {Operation: opencdc.OperationDelete, Key: opencdc.RawData("k")},
		"line break": rec("9", "a\nb"),
	} {
		if n, err := nd.Write(context.Background(), []opencdc.Record{records[0], bad}); n != 0 || destCode(err) != CodeDestBatchRecord {
			t.Fatalf("%s: n=%d err=%v", name, n, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != before {
		t.Fatal("a refused batch was partly sent")
	}
}

func TestDestination_LegacyStatusHandling(t *testing.T) {
	srv, n := statusServer(http.StatusAccepted)
	defer srv.Close()
	d := openDestination(t, srv.URL, map[string]string{"legacyStatusHandling": "true"})
	if c, err := d.Write(context.Background(), []opencdc.Record{rec("1", "a")}); err != nil || c != 1 {
		t.Fatalf("legacy 202: %d %v", c, err)
	}
	srv503, n503 := statusServer(http.StatusServiceUnavailable)
	defer srv503.Close()
	dl := openDestination(t, srv503.URL, map[string]string{"legacyStatusHandling": "true"})
	if _, err := dl.Write(context.Background(), []opencdc.Record{rec("1", "a")}); destCode(err) != CodeDestRejected || n503.Load() != 1 {
		t.Fatalf("legacy 503 must fail untried: %v %d", err, n503.Load())
	}
	_ = n
}

// No connector id, no namespace for the key: Open refuses instead of inventing
// one. Turning the key off is the explicit alternative.
func TestDestination_RefusesToOpenWithoutAConnectorID(t *testing.T) {
	saved := testConnectorID
	testConnectorID = ""
	defer func() { testConnectorID = saved }()
	all := map[string]string{"url": "http://localhost:1/x", "validateConnection": "false"}
	d := &Destination{}
	if err := sdk.Util.ParseConfig(context.Background(), all, d.Config(), Connector.NewSpecification().DestinationParams); err != nil {
		t.Fatal(err)
	}
	if err := d.Open(context.Background()); destCode(err) != CodeDestConnectorIDMissing {
		t.Fatalf("got %v", err)
	}
	all["idempotencyKeyEnabled"] = "false"
	d2 := &Destination{}
	if err := sdk.Util.ParseConfig(context.Background(), all, d2.Config(), Connector.NewSpecification().DestinationParams); err != nil {
		t.Fatal(err)
	}
	if err := d2.Open(context.Background()); err != nil {
		t.Fatalf("with the key off no connector id is needed: %v", err)
	}
}
