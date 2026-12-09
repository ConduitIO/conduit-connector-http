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
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

func startServer(t *testing.T, cfg httpcore.ServerConfig, h http.Handler) (*httpcore.Server, string) {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	s, err := httpcore.NewServer(cfg, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, "http://" + s.Addr().String()
}

func TestServer_ShutdownWaitsForHandlers(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	s, url := startServer(t, httpcore.ServerConfig{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	type result struct {
		code int
		err  error
	}
	got := make(chan result, 1)
	go func() {
		resp, err := httpGet(url)
		if err != nil {
			got <- result{err: err}
			return
		}
		resp.Body.Close()
		got <- result{code: resp.StatusCode}
	}()
	<-entered
	shut := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shut <- s.Shutdown(ctx)
	}()
	select {
	case err := <-shut:
		t.Fatalf("Shutdown returned %v while a handler was in flight", err)
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	if err := <-shut; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if r := <-got; r.err != nil || r.code != 200 {
		t.Fatalf("in-flight request: %+v", r)
	}
	if err := <-s.Done(); err != nil {
		t.Fatalf("Done: %v", err)
	}
	if resp, err := httpGet(url); err == nil {
		resp.Body.Close()
		t.Fatal("server still accepting after Shutdown")
	}
}

func TestServer_ShutdownDeadlineClosesConnections(t *testing.T) {
	entered := make(chan struct{})
	s, url := startServer(t, httpcore.ServerConfig{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	}))
	errc := make(chan error, 1)
	go func() {
		resp, err := httpGet(url)
		if err == nil {
			resp.Body.Close()
		}
		errc <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown: %v, want deadline exceeded", err)
	}
	// The unanswered request ends without a 2xx.
	if err := <-errc; err == nil {
		t.Fatal("request answered although the server was force closed")
	}
}

func TestServer_TimeoutsAreSet(t *testing.T) {
	// A slow-loris client that never finishes its headers is cut off.
	_, url := startServer(t, httpcore.ServerConfig{ReadHeaderTimeout: 100 * time.Millisecond},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	addr := strings.TrimPrefix(url, "http://")
	c, err := (&netDialer{}).dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, _ = c.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\nX-Slow: "))
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	// Whether the server writes a 408 first or just closes, it must end the
	// connection before our read deadline.
	_, err = io.Copy(io.Discard, c)
	if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() { //nolint:errorlint // test
		t.Fatal("server did not close the slow connection within the read deadline")
	}
}

func TestReadBody(t *testing.T) {
	tests := []struct {
		name string
		body string
		max  int64
		want int // 0 = ok
	}{
		{"within limit", "hello", 5, 0},
		{"over limit", "hello!", 5, http.StatusRequestEntityTooLarge},
		{"empty", "", 5, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			b, err := httpcore.ReadBody(w, r, tc.max)
			if tc.want == 0 {
				if err != nil || string(b) != tc.body {
					t.Fatalf("got %q %v", b, err)
				}
				return
			}
			var be *httpcore.BodyError
			if !errors.As(err, &be) || be.Status != tc.want {
				t.Fatalf("got %v, want status %d", err, tc.want)
			}
		})
	}
	t.Run("client went away mid-body", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "/", io.MultiReader(strings.NewReader("ab"), errReader{io.ErrUnexpectedEOF}))
		_, err := httpcore.ReadBody(httptest.NewRecorder(), r, 100)
		var be *httpcore.BodyError
		if !errors.As(err, &be) || be.Status != http.StatusBadRequest {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("read deadline is 408", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "/", errReader{timeoutError{}})
		_, err := httpcore.ReadBody(httptest.NewRecorder(), r, 100)
		var be *httpcore.BodyError
		if !errors.As(err, &be) || be.Status != http.StatusRequestTimeout {
			t.Fatalf("got %v", err)
		}
	})
}

func TestDeclaredTooLarge(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("abcdef"))
	if !httpcore.DeclaredTooLarge(r, 5) || httpcore.DeclaredTooLarge(r, 6) {
		t.Fatal("DeclaredTooLarge")
	}
	r.ContentLength = -1 // chunked: unknown, decided by ReadBody
	if httpcore.DeclaredTooLarge(r, 1) {
		t.Fatal("unknown length is not 'declared'")
	}
}

func TestIsLoopbackAddr(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:8080": true, "localhost:80": true, "[::1]:80": true, "127.0.0.1": true,
		":8080": false, "0.0.0.0:80": false, "10.0.0.1:80": false, "example.com:80": false, "": false,
	} {
		if got := httpcore.IsLoopbackAddr(addr); got != want {
			t.Errorf("%q: got %v want %v", addr, got, want)
		}
	}
}

func TestIPLimiter(t *testing.T) {
	var nilLimiter *httpcore.IPLimiter
	if !nilLimiter.Allow(httptest.NewRequest("POST", "/", nil)) {
		t.Fatal("nil limiter must allow")
	}
	if httpcore.NewIPLimiter(0, 1, 10) != nil {
		t.Fatal("rps 0 disables the limiter")
	}
	l := httpcore.NewIPLimiter(0.001, 2, 2)
	from := func(addr string) *http.Request {
		r := httptest.NewRequest("POST", "/", nil)
		r.RemoteAddr = addr
		return r
	}
	if !l.Allow(from("1.1.1.1:1")) || !l.Allow(from("1.1.1.1:2")) || l.Allow(from("1.1.1.1:3")) {
		t.Fatal("burst of 2 per address, ports ignored")
	}
	if !l.Allow(from("2.2.2.2:1")) {
		t.Fatal("another address has its own bucket")
	}
	// A third address evicts the least recently seen; the table stays bounded.
	for i := 0; i < 50; i++ {
		l.Allow(from("9.9.9." + string(rune('0'+i%10)) + ":1"))
	}
}
