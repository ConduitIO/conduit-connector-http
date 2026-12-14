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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/preset"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestDestination_PresetConfigRefusals(t *testing.T) {
	base := map[string]string{"preset": "splunk-hec", "auth.token": "tok"}
	for name, tc := range map[string]struct {
		url string
		cfg map[string]string
	}{
		"unknown preset":        {"http://h:8088", map[string]string{"preset": "sentinel"}},
		"no token":              {"http://h:8088", map[string]string{"auth.token": ""}},
		"templated url":         {"http://h:8088/{{.Key}}", nil},
		"url with a query":      {"http://h:8088?x=1", nil},
		"method":                {"http://h:8088", map[string]string{"method": "PUT"}},
		"batch mode":            {"http://h:8088", map[string]string{"batchMode": "ndjson"}},
		"accept status":         {"http://h:8088", map[string]string{"acceptStatus": "202"}},
		"follow redirects":      {"http://h:8088", map[string]string{"followRedirects": "true"}},
		"legacy status":         {"http://h:8088", map[string]string{"legacyStatusHandling": "true"}},
		"params":                {"http://h:8088", map[string]string{"params.token": "x"}},
		"authorization header":  {"http://h:8088", map[string]string{"headers": "Authorization: Splunk x"}},
		"unknown ack mode":      {"http://h:8088", map[string]string{"splunk.ack": "none"}},
		"zero ack timeout":      {"http://h:8088", map[string]string{"splunk.ack.timeout": "0s"}},
		"token without preset":  {"http://h:8088", map[string]string{"preset": "none"}},
		"metadata endpoint url": {"http://169.254.169.254", nil},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := map[string]string{}
			for k, v := range base {
				cfg[k] = v
			}
			for k, v := range tc.cfg {
				cfg[k] = v
			}
			if err := configureErr(tc.url, cfg); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	if err := configureErr("http://h:8088/prefix", base); err != nil {
		t.Fatalf("a base url with a path prefix is valid: %v", err)
	}
}

// miniHEC answers like HEC with indexer acknowledgment enabled and keeps the
// bodies it received.
type miniHEC struct {
	mu      sync.Mutex
	bodies  []string
	headers []http.Header
	acks    int
}

func (m *miniHEC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, _ := io.ReadAll(r.Body)
	switch r.URL.Path {
	case "/prefix/services/collector/health":
		_, _ = io.WriteString(w, `{"text":"HEC is healthy","code":17}`)
	case "/prefix/services/collector/ack":
		m.acks++
		_, _ = io.WriteString(w, `{"acks":{"0":true}}`)
	case "/prefix/services/collector/event":
		m.bodies = append(m.bodies, string(b))
		m.headers = append(m.headers, r.Header.Clone())
		_, _ = io.WriteString(w, `{"text":"Success","code":0,"ackId":0}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestDestination_SplunkPresetWritesThroughHEC(t *testing.T) {
	hec := &miniHEC{}
	srv := httptest.NewServer(hec)
	defer srv.Close()
	dest := openDestination(t, srv.URL+"/prefix", map[string]string{
		"preset": "splunk-hec", "auth.token": "tok", "validateConnection": "true",
		"splunk.index": "main", "splunk.sourcetype": "conduit",
	})
	recs := []opencdc.Record{
		{Position: opencdc.Position("1"), Payload: opencdc.Change{After: opencdc.RawData(`{"a":1}`)}},
		{Position: opencdc.Position("2"), Payload: opencdc.Change{After: opencdc.RawData(`text`)}},
	}
	n, err := dest.Write(context.Background(), recs)
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	hec.mu.Lock()
	defer hec.mu.Unlock()
	want := `{"event":{"a":1},"index":"main","sourcetype":"conduit"}` + "\n" + `{"event":"text","index":"main","sourcetype":"conduit"}`
	if len(hec.bodies) != 1 || hec.bodies[0] != want {
		t.Fatalf("bodies %q", hec.bodies)
	}
	h := hec.headers[0]
	if h.Get("Authorization") != "Splunk tok" || h.Get("X-Splunk-Request-Channel") == "" || h.Get("Idempotency-Key") != "" {
		t.Fatalf("headers %v", h)
	}
	// One ack poll from the Open check, at least one for the write.
	if hec.acks < 2 {
		t.Fatalf("acks polled %d times", hec.acks)
	}
	if v := testutil.ToFloat64(metricAckMode.WithLabelValues(testConnectorID, "splunk-hec", "acknowledged-async")); v != 1 {
		t.Fatalf("ack mode gauge = %v", v)
	}
}

func TestDestination_SplunkPresetAcceptedModeGauge(t *testing.T) {
	srv := httptest.NewServer(&miniHEC{})
	defer srv.Close()
	dest := openDestination(t, srv.URL+"/prefix", map[string]string{"preset": "splunk-hec", "auth.token": "tok", "splunk.ack": "accepted"})
	if v := testutil.ToFloat64(metricAckMode.WithLabelValues(testConnectorID, "splunk-hec", "accepted")); v != 1 {
		t.Fatalf("ack mode gauge = %v", v)
	}
	if err := dest.Teardown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c := testutil.CollectAndCount(metricAckMode); c != 0 {
		t.Fatalf("%d series left after Teardown", c)
	}
}

func TestDestination_SplunkPresetOpenRefusesTokenWithoutIndexerAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/health") {
			_, _ = io.WriteString(w, `{"text":"HEC is healthy","code":17}`)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"text":"ACK is disabled","code":14}`)
	}))
	defer srv.Close()
	all := map[string]string{"url": srv.URL, "preset": "splunk-hec", "auth.token": "tok"}
	dest := &Destination{}
	ctx := context.Background()
	if err := sdkParse(ctx, all, dest); err != nil {
		t.Fatal(err)
	}
	err := dest.Open(ctx)
	var herr *httpcore.Error
	if !errors.As(err, &herr) || herr.Code != preset.CodeConfigRejected {
		t.Fatalf("want %s, got %v", preset.CodeConfigRejected, err)
	}
}

func sdkParse(ctx context.Context, cfg map[string]string, d *Destination) error {
	return sdk.Util.ParseConfig(ctx, cfg, d.Config(), Connector.NewSpecification().DestinationParams)
}

// "splunk.ack" is both a setting and the prefix of "splunk.ack.timeout": both parse.
func TestDestination_PresetSettingsParse(t *testing.T) {
	d := &Destination{}
	err := sdkParse(context.Background(), map[string]string{
		"url": "http://h:8088", "preset": "splunk-hec", "auth.token": "tok",
		"splunk.ack": "accepted", "splunk.ack.timeout": "5s", "splunk.ack.pollInterval": "250ms",
	}, d)
	if err != nil {
		t.Fatal(err)
	}
	c := d.config
	if c.SplunkAck != "accepted" || c.SplunkAckTimeout.String() != "5s" || c.SplunkAckPollInterval.String() != "250ms" {
		t.Fatalf("parsed %q %s %s", c.SplunkAck, c.SplunkAckTimeout, c.SplunkAckPollInterval)
	}
	d = &Destination{}
	if err := sdkParse(context.Background(), map[string]string{"url": "http://h:8088", "preset": "splunk-hec", "auth.token": "tok"}, d); err != nil {
		t.Fatal(err)
	}
	if d.config.SplunkAck != "indexer" {
		t.Fatalf("default ack mode %q, want indexer", d.config.SplunkAck)
	}
}
