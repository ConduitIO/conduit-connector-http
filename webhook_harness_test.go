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
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// whHarness runs a real webhook source behind the SDK middleware and plays
// the pipeline: the test decides when each record is read and acked.
type whHarness struct {
	t      *testing.T
	inner  *Source
	src    sdk.Source
	ctx    context.Context
	cancel context.CancelFunc // the stop signal (Open's context)
	url    string
}

func baseWebhookConfig() map[string]string {
	return map[string]string{
		"mode":               "webhook",
		"listen.addr":        "127.0.0.1:0",
		"auth.mode":          "bearer",
		"auth.bearer.tokens": "tok",
		"sender.profile":     "custom",
		"sender.deadline":    "10s",
		"sender.retryWindow": "2h",
		"ackTimeout":         "2s",
		"shutdownGrace":      "1s",
		"validateConnection": "false",
	}
}

func newWebhookConfig(over map[string]string) map[string]string {
	cfg := baseWebhookConfig()
	maps.Copy(cfg, over)
	return cfg
}

// parseWebhook configures a Source from cfg without opening it.
func parseWebhook(ctx context.Context, cfg map[string]string) (*Source, sdk.Source, error) {
	inner := &Source{}
	src := sdk.SourceWithMiddleware(inner)
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		return nil, nil, err
	}
	return inner, src, nil
}

func newHarness(t *testing.T, over map[string]string) *whHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	inner, src, err := parseWebhook(ctx, newWebhookConfig(over))
	if err != nil {
		cancel()
		t.Fatalf("configure: %v", err)
	}
	if err := src.Open(ctx, nil); err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	h := &whHarness{t: t, inner: inner, src: src, ctx: ctx, cancel: cancel}
	scheme := "http://"
	if over["tls.certFile"] != "" {
		scheme = "https://"
	}
	h.url = scheme + inner.webhook.Addr()
	t.Cleanup(func() {
		cancel()
		_ = src.Teardown(context.Background())
	})
	return h
}

// result is what a sender sees.
type result struct {
	status int
	header http.Header
	body   string
	err    error
	at     time.Time
}

// post sends a request in the background and delivers its outcome on the
// returned channel (exactly one value).
func (h *whHarness) post(body string, hdr map[string]string) <-chan result {
	out := make(chan result, 1)
	go func() {
		out <- h.postSync(body, hdr)
	}()
	return out
}

func (h *whHarness) postSync(body string, hdr map[string]string) result {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.url+"/", bytes.NewReader([]byte(body)))
	if err != nil {
		return result{err: err}
	}
	req.Header.Set("Authorization", "Bearer tok")
	for k, v := range hdr {
		if v == "" {
			req.Header.Del(k)
			continue
		}
		req.Header.Set(k, v)
	}
	c := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := c.Do(req)
	if err != nil {
		return result{err: err, at: time.Now()}
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return result{status: resp.StatusCode, header: resp.Header, body: string(b), at: time.Now()}
}

// read returns the next record the source hands to the SDK, or fails after d.
func (h *whHarness) read(d time.Duration) (opencdc.Record, bool) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	rec, err := h.src.Read(ctx)
	if err != nil {
		return opencdc.Record{}, false
	}
	return rec, true
}

func (h *whHarness) mustRead() opencdc.Record {
	h.t.Helper()
	rec, ok := h.read(5 * time.Second)
	if !ok {
		h.t.Fatal("no record became available")
	}
	return rec
}

func (h *whHarness) ack(rec opencdc.Record) {
	h.t.Helper()
	if err := h.src.Ack(context.Background(), rec.Position); err != nil {
		h.t.Fatalf("ack: %v", err)
	}
}

// expect waits for a result or fails.
func expect(t *testing.T, ch <-chan result, d time.Duration) result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(d):
		t.Fatal("no response within", d)
		return result{}
	}
}

// pending reports whether no response has arrived yet (after waiting d).
func pending(ch <-chan result, d time.Duration) (result, bool) {
	select {
	case r := <-ch:
		return r, false
	case <-time.After(d):
		return result{}, true
	}
}

func is2xx(r result) bool { return r.err == nil && r.status >= 200 && r.status < 300 }

func asCoded(err error, target **httpcore.Error) bool { return errors.As(err, target) }

// dialTCP opens a raw connection (for requests the HTTP client cannot send).
func dialTCP(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
