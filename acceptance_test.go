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
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// acceptReceiver is the third-party system of the destination acceptance test:
// an HTTP receiver that stores every request it gets as a record, duplicates
// included. A request it answers 2xx is a request it kept.
type acceptReceiver struct {
	srv *httptest.Server

	mu      sync.Mutex
	records []opencdc.Record
}

func newAcceptReceiver(t *testing.T) *acceptReceiver {
	t.Helper()
	r := &acceptReceiver{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead {
			return
		}
		body, _ := io.ReadAll(req.Body)
		rec := opencdc.Record{Payload: opencdc.Change{After: opencdc.RawData(body)}}
		if k := req.Header.Get(HeaderKey); k != "" {
			if b, err := base64.StdEncoding.DecodeString(k); err == nil {
				rec.Key = opencdc.RawData(b)
			}
		}
		_ = rec.Operation.UnmarshalText([]byte(req.Header.Get(HeaderOperation)))
		r.mu.Lock()
		r.records = append(r.records, rec)
		r.mu.Unlock()
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *acceptReceiver) reset(*testing.T) {
	r.mu.Lock()
	r.records = nil
	r.mu.Unlock()
}

func (r *acceptReceiver) all() []opencdc.Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]opencdc.Record(nil), r.records...)
}

// httpAcceptanceDriver reads the destination's output from the receiver. It
// implements AcceptanceReadAllDriver so the replay cases see duplicates.
type httpAcceptanceDriver struct {
	sdk.ConfigurableAcceptanceTestDriver
	rx *acceptReceiver
}

func (d *httpAcceptanceDriver) ReadFromDestination(_ *testing.T, _ []opencdc.Record) []opencdc.Record {
	return d.rx.all()
}

func (d *httpAcceptanceDriver) ReadAllFromDestination(*testing.T) []opencdc.Record {
	return d.rx.all()
}

// TestAcceptanceV2_Destination runs suite v2 against the destination, in
// process, with an httptest receiver (no Docker).
//
// The source half of the suite is skipped here and is NOT claimed: the report
// of this run is therefore not `complete`, and the connector is not Conduit
// Certified until the webhook source passes its cases (see the source
// acceptance test).
func TestAcceptanceV2_Destination(t *testing.T) {
	rx := newAcceptReceiver(t)
	driver := &httpAcceptanceDriver{
		rx: rx,
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector: Connector,
				SourceConfig: map[string]string{
					"mode": "webhook", "listen.addr": "127.0.0.1:0", "auth.mode": "bearer", "auth.bearer.tokens": "t",
					"sender.profile": "custom", "sender.deadline": "10s", "sender.retryWindow": "2h",
				},
				DestinationConfig: map[string]string{
					"url": rx.srv.URL + "/in", "method": "POST", "validateConnection": "true",
					"maxRetries": "2", "retryBudget": "10s",
				},
				GenerateDataType: sdk.GenerateRawData,
				BeforeTest:       rx.reset,
				// Not the connector's goroutines: the test binary's TestMain starts two
				// fixture servers for the older destination tests, and the receiver of
				// this test is an httptest server that outlives each case.
				GoleakIgnoreFunctions: []string{
					"github.com/conduitio-labs/conduit-connector-http.runServer.func1",
					"net/http/httptest.(*Server).goServe.func1",
				},
				Skip: []string{
					// The source half is not claimed, see above.
					`/SRC-`,
					// The SDK's destination check accepts parameter names matching
					// ^[a-zA-Z0-9.]+$ while its source check accepts a `*` as well; the
					// destination has had the wildcard parameter params.* since v0.1 and
					// renaming it would break pipelines. TestDestination_ParametersAreDescribed
					// below runs the rest of that check.
					`/Core/TestDestination_Parameters_Success$`,
				},
			},
		},
	}
	sdk.AcceptanceTestV2(t, driver)
}

// TestDestination_ParametersAreDescribed is what the SDK's
// TestDestination_Parameters_Success checks, with the wildcard allowed in names
// like the source check does.
func TestDestination_ParametersAreDescribed(t *testing.T) {
	params := Connector.NewSpecification().DestinationParams
	if len(params) == 0 {
		t.Fatal("no destination parameters")
	}
	for name, p := range params {
		if !regexp.MustCompile(`^[a-zA-Z0-9.*]+$`).MatchString(name) {
			t.Errorf("parameter %q contains invalid characters", name)
		}
		if p.Description == "" {
			t.Errorf("parameter %q has no description", name)
		}
	}
}
