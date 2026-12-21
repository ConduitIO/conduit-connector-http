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
	"os"
	"path/filepath"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/dop251/goja"
)

// The SDK's Teardown waits for the read-ahead goroutine (batching on) and any
// in-flight Open after cancelling their context, and gives up after 30 s with
// sdk.source.reader_not_stopped, skipping the connector's own Teardown. These
// tests run the source behind the real middleware with batching on and check
// that cancelling the stop signal while a Read is blocked lets Teardown finish
// quickly, in every place a poll-mode Read can be blocked.

const teardownBudget = 5 * time.Second

// openBatched opens a source behind the SDK middleware with a read-ahead
// goroutine (sdk.batch.size > 1). cancel is the stop signal (Open's ctx).
func openBatched(t *testing.T, cfg map[string]string) (src sdk.Source, cancel context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cfg["sdk.batch.size"] = "2"
	cfg["sdk.batch.delay"] = "50ms"
	src = NewSource()
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		cancel()
		t.Fatalf("configure: %v", err)
	}
	if err := src.Open(ctx, nil); err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	return src, cancel
}

// readInBackground calls ReadN like the SDK's Run loop would, with its own
// cancellable context, and reports when it returned.
func readInBackground(src sdk.Source) (cancel context.CancelFunc, done <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	d := make(chan struct{})
	go func() {
		defer close(d)
		_, _ = src.ReadN(ctx, 2)
	}()
	return cancel, d
}

func assertTeardownPrompt(t *testing.T, src sdk.Source, stop, stopRead context.CancelFunc, readDone <-chan struct{}) {
	t.Helper()
	// Give the read-ahead goroutine time to enter the connector's Read.
	time.Sleep(300 * time.Millisecond)
	stop()
	stopRead()
	ctx, cancel := context.WithTimeout(context.Background(), teardownBudget)
	defer cancel()
	start := time.Now()
	if err := src.Teardown(ctx); err != nil {
		t.Fatalf("Teardown after %v: %v", time.Since(start), err)
	}
	select {
	case <-readDone:
	case <-time.After(teardownBudget):
		t.Fatal("ReadN did not return after Teardown")
	}
}

// TestSource_Teardown_ScriptLoopsForever: a getRequestData script that never
// returns must not keep Read, and so Teardown, alive past the stop signal.
func TestSource_Teardown_ScriptLoopsForever(t *testing.T) {
	script := filepath.Join(t.TempDir(), "loop.js")
	if err := os.WriteFile(script, []byte("function getRequestData(cfg, prev, pos) { while (true) {} }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	src, stop := openBatched(t, map[string]string{
		"url":                   "http://127.0.0.1:1/never",
		"validateConnection":    "false",
		"script.getRequestData": script,
	})
	stopRead, readDone := readInBackground(src)
	assertTeardownPrompt(t, src, stop, stopRead, readDone)
}

// TestSource_Teardown_ParseScriptLoopsForever is the same for parseResponse.
func TestSource_Teardown_ParseScriptLoopsForever(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	script := filepath.Join(t.TempDir(), "loop.js")
	if err := os.WriteFile(script, []byte("function parseResponse(bytes) { while (true) {} }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	src, stop := openBatched(t, map[string]string{
		"url":                  srv.URL,
		"validateConnection":   "false",
		"script.parseResponse": script,
	})
	stopRead, readDone := readInBackground(src)
	assertTeardownPrompt(t, src, stop, stopRead, readDone)
}

// TestSource_Teardown_ServerNeverAnswers: Read blocked in the HTTP call.
func TestSource_Teardown_ServerNeverAnswers(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	src, stop := openBatched(t, map[string]string{"url": srv.URL, "validateConnection": "false"})
	stopRead, readDone := readInBackground(src)
	assertTeardownPrompt(t, src, stop, stopRead, readDone)
}

// TestSource_Teardown_WaitingForPollingPeriod: Read blocked on the rate
// limiter between polls.
func TestSource_Teardown_WaitingForPollingPeriod(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("x"))
	}))
	t.Cleanup(srv.Close)
	src, stop := openBatched(t, map[string]string{"url": srv.URL, "validateConnection": "false", "pollingPeriod": "1h"})
	// The first poll is immediate; the second waits an hour.
	time.Sleep(300 * time.Millisecond)
	stopRead, readDone := readInBackground(src)
	assertTeardownPrompt(t, src, stop, stopRead, readDone)
}

// TestSource_Teardown_ConnectionTestHangs: Open itself blocked in the
// validateConnection HEAD request. The SDK cancels Open's ctx at Teardown and
// waits for Open to return.
func TestSource_Teardown_ConnectionTestHangs(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	ctx, stop := context.WithCancel(context.Background())
	src := NewSource()
	cfg := map[string]string{"url": srv.URL, "validateConnection": "true", "sdk.batch.size": "2"}
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	openDone := make(chan error, 1)
	go func() { openDone <- src.Open(ctx, nil) }()
	time.Sleep(300 * time.Millisecond)
	stop()
	tctx, cancel := context.WithTimeout(context.Background(), teardownBudget)
	defer cancel()
	if err := src.Teardown(tctx); err != nil {
		t.Fatalf("Teardown: %v", err)
	}
	select {
	case err := <-openDone:
		if err == nil {
			t.Fatal("Open succeeded against a server that never answers")
		}
	case <-time.After(teardownBudget):
		t.Fatal("Open did not return")
	}
}

// TestSource_Teardown_WebhookReadBlocked: webhook mode Read waits for a
// request that never comes.
func TestSource_Teardown_WebhookReadBlocked(t *testing.T) {
	cfg := newWebhookConfig(nil)
	src, stop := openBatched(t, cfg)
	stopRead, readDone := readInBackground(src)
	assertTeardownPrompt(t, src, stop, stopRead, readDone)
}

// TestSource_Teardown_WithoutOpen and after a failed Open release nothing and
// do not hang.
func TestSource_Teardown_AfterFailedOpen(t *testing.T) {
	src := NewSource()
	ctx := context.Background()
	cfg := map[string]string{"url": "http://127.0.0.1:1/", "validateConnection": "true"}
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	if err := src.Open(ctx, nil); err == nil {
		t.Fatal("expected Open to fail: nothing listens on port 1")
	}
	if err := src.Teardown(ctx); err != nil {
		t.Fatalf("Teardown after failed Open: %v", err)
	}
	if err := src.Open(ctx, nil); err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("Open after Teardown must fail, got %v", err)
	}
}

// TestSource_Open_TopLevelLoopInterrupted: the script's top-level code runs in
// Open (newFunction), not in Read. A top-level loop must let Open return when
// its ctx is cancelled, or the SDK's Teardown waits 30 s for Open and gives up
// with sdk.source.reader_not_stopped while a goroutine spins until exit.
func TestSource_Open_TopLevelLoopInterrupted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)

	for _, tc := range []struct{ name, param, script string }{
		{"getRequestData", "script.getRequestData", "while (true) {}\nfunction getRequestData(cfg, prev, pos) {}\n"},
		{"parseResponse", "script.parseResponse", "while (true) {}\nfunction parseResponse(bytes) {}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := filepath.Join(t.TempDir(), "top.js")
			if err := os.WriteFile(script, []byte(tc.script), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := map[string]string{
				"url":                srv.URL,
				"validateConnection": "false",
				tc.param:             script,
				"sdk.batch.size":     "2",
				"sdk.batch.delay":    "50ms",
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			src := NewSource()
			if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
				t.Fatalf("configure: %v", err)
			}
			openErr := make(chan error, 1)
			go func() { openErr <- src.Open(ctx, nil) }()

			time.Sleep(300 * time.Millisecond) // let Open enter the script
			cancel()

			select {
			case err := <-openErr:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Open returned %v, want context.Canceled", err)
				}
			case <-time.After(teardownBudget):
				t.Fatal("Open did not return after its ctx was cancelled")
			}

			tctx, tcancel := context.WithTimeout(context.Background(), teardownBudget)
			defer tcancel()
			start := time.Now()
			if err := src.Teardown(tctx); err != nil {
				t.Fatalf("Teardown after %v: %v", time.Since(start), err)
			}
		})
	}
}

// TestNewJSBuilders_TopLevelLoopInterrupted is the same without the SDK
// middleware: constructing the builder/parser returns on ctx cancel.
func TestNewJSBuilders_TopLevelLoopInterrupted(t *testing.T) {
	script := filepath.Join(t.TempDir(), "top.js")
	if err := os.WriteFile(script, []byte("while (true) {}\nfunction getRequestData() {}\nfunction parseResponse() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	builders := map[string]func(context.Context) error{
		"request": func(ctx context.Context) error {
			_, err := newJSRequestBuilder(ctx, SourceConfig{}, script)
			return err
		},
		"response": func(ctx context.Context) error {
			_, err := newJSResponseParser(ctx, script)
			return err
		},
	}
	for name, build := range builders {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- build(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("got %v, want context.DeadlineExceeded", err)
				}
			case <-time.After(teardownBudget):
				t.Fatal("constructor did not return after ctx expired")
			}
		})
	}
}

// TestRunInterruptible_RuntimeUsableAfterInterrupt: an interrupted call must
// not leave the interrupt flag set, or every later call on the same runtime
// (the next poll) would fail at once.
func TestRunInterruptible_RuntimeUsableAfterInterrupt(t *testing.T) {
	rt := goja.New()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := runInterruptible(ctx, rt, func() (goja.Value, error) {
		return rt.RunString("while (true) {}")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first call: got %v, want context.DeadlineExceeded", err)
	}

	v, err := runInterruptible(context.Background(), rt, func() (goja.Value, error) {
		return rt.RunString("1 + 1")
	})
	if err != nil {
		t.Fatalf("second call on the same runtime failed: %v", err)
	}
	if v.ToInteger() != 2 {
		t.Fatalf("second call returned %v, want 2", v)
	}
}

// TestRunInterruptible_StaleInterruptCleared: ctx is cancelled after the
// script's last interruptible point (here: while no script code is running),
// so goja never consumes the interrupt and it stays set on the runtime. This is
// the race between a call finishing and its ctx being cancelled. Without
// ClearInterrupt the next call, with a healthy ctx, fails at once with an
// InterruptedError.
func TestRunInterruptible_StaleInterruptCleared(t *testing.T) {
	rt := goja.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := runInterruptible(ctx, rt, func() (goja.Value, error) {
		cancel()
		time.Sleep(100 * time.Millisecond) // the watcher applies the interrupt
		return goja.Undefined(), nil
	})
	if err != nil {
		t.Fatalf("first call: %v", err)
	}

	v, err := runInterruptible(context.Background(), rt, func() (goja.Value, error) {
		return rt.RunString("1 + 1")
	})
	if err != nil {
		t.Fatalf("call with a fresh ctx on the same runtime failed: %v", err)
	}
	if v.ToInteger() != 2 {
		t.Fatalf("got %v, want 2", v)
	}
}
