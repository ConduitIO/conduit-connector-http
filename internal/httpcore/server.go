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

package httpcore

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
)

// Server timeouts. Bento's http_server builds its server with none (the design
// document's premise H8); every field here is set.
const (
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultReadTimeout       = 30 * time.Second
	DefaultIdleTimeout       = 60 * time.Second
	DefaultMaxHeaderBytes    = 64 << 10
	// DefaultMaxBodyBytes is the default body size limit (1 MiB).
	DefaultMaxBodyBytes = 1 << 20
)

// TLSConfig configures TLS for the server. With ClientCAFile the server
// requires and verifies a client certificate (mTLS).
type TLSConfig struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string
}

// ServerConfig configures a Server. Zero timeouts take the defaults;
// WriteTimeout has no default because it depends on the caller's ack timeout.
type ServerConfig struct {
	Addr              string
	TLS               *TLSConfig
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	MaxHeaderBytes    int
}

// Server wraps net/http's Server with bounded timeouts and an explicit
// listen/serve/shutdown lifecycle.
type Server struct {
	srv *http.Server
	tls *tls.Config

	mu   sync.Mutex
	ln   net.Listener
	done chan error
}

// NewServer validates cfg and returns an unstarted Server. It reads the TLS
// files so a bad certificate fails here, not on the first request.
func NewServer(cfg ServerConfig, h http.Handler) (*Server, error) {
	if h == nil {
		return nil, configErrorf("", "pass a handler", "server needs a handler")
	}
	if cfg.Addr == "" {
		return nil, configErrorf("addr", "set a listen address such as :8080", "server needs an address")
	}
	def := func(v, d time.Duration) time.Duration {
		if v == 0 {
			return d
		}
		return v
	}
	s := &Server{done: make(chan error, 1)}
	s.srv = &http.Server{
		Addr:              cfg.Addr,
		Handler:           h,
		ReadHeaderTimeout: def(cfg.ReadHeaderTimeout, DefaultReadHeaderTimeout),
		ReadTimeout:       def(cfg.ReadTimeout, DefaultReadTimeout),
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       def(cfg.IdleTimeout, DefaultIdleTimeout),
		MaxHeaderBytes:    DefaultMaxHeaderBytes,
	}
	if cfg.MaxHeaderBytes > 0 {
		s.srv.MaxHeaderBytes = cfg.MaxHeaderBytes
	}
	if cfg.TLS != nil {
		tc, err := LoadTLS(*cfg.TLS)
		if err != nil {
			return nil, err
		}
		s.tls = tc
	}
	return s, nil
}

// LoadTLS builds the server's *tls.Config (TLS 1.2 minimum).
func LoadTLS(c TLSConfig) (*tls.Config, error) {
	if c.CertFile == "" || c.KeyFile == "" {
		return nil, configErrorf("tls", "set tls.certFile and tls.keyFile together", "TLS needs a certificate and a key")
	}
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, &Error{Code: CodeConfigInvalid, Path: "tls.certFile", Msg: "cannot load the certificate and key",
			Fix: "check both files exist and match", Err: err}
	}
	tc := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if c.ClientCAFile != "" {
		pem, err := os.ReadFile(c.ClientCAFile)
		if err != nil {
			return nil, &Error{Code: CodeConfigInvalid, Path: "tls.clientCAFile", Msg: "cannot read the client CA file",
				Fix: "check the path", Err: err}
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, configErrorf("tls.clientCAFile", "provide a PEM file with at least one certificate",
				"no certificate found in the client CA file")
		}
		tc.ClientCAs = pool
		tc.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tc, nil
}

// Start binds the listener and serves in the background. It returns once the
// port is bound, so Addr is valid. Serve errors other than a clean shutdown
// arrive on Done.
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return errors.New("httpcore: server already started")
	}
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.srv.Addr)
	if err != nil {
		return fmt.Errorf("httpcore: listen on %q: %w", s.srv.Addr, err)
	}
	if s.tls != nil {
		ln = tls.NewListener(ln, s.tls)
	}
	s.ln = ln
	go func() {
		err := s.srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		s.done <- err
		close(s.done)
	}()
	return nil
}

// Addr returns the bound address, or nil before Start.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Done yields the serve result (nil after a clean shutdown) and is then closed.
func (s *Server) Done() <-chan error { return s.done }

// Shutdown stops accepting and waits for in-flight handlers until ctx ends;
// it does not cut a handler short. If ctx ends first the remaining
// connections are closed and the context error is returned.
func (s *Server) Shutdown(ctx context.Context) error {
	err := s.srv.Shutdown(ctx)
	if err != nil {
		_ = s.srv.Close()
	}
	return err
}

// Close closes the listener and every connection immediately.
func (s *Server) Close() error { return s.srv.Close() }

// BodyError is returned by ReadBody. Status is the HTTP status to answer.
type BodyError struct {
	Status int
	Err    error
}

// Error implements error.
func (e *BodyError) Error() string {
	return fmt.Sprintf("httpcore: reading body: status %d: %v", e.Status, e.Err)
}

// Unwrap returns the underlying error.
func (e *BodyError) Unwrap() error { return e.Err }

// DeclaredTooLarge reports whether the request declares a Content-Length over
// limit, which a caller answers with 413 without reading the body.
func DeclaredTooLarge(r *http.Request, limit int64) bool {
	return r.ContentLength > limit
}

// ReadBody reads the whole body with a hard limit. Over the limit is status
// 413, a read deadline is 408, anything else (a client that went away
// mid-body) is 400. The returned bytes are exactly what arrived: HMAC
// verification runs over them, before any parsing.
func ReadBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err == nil {
		return b, nil
	}
	var mbe *http.MaxBytesError
	var ne net.Error
	switch {
	case errors.As(err, &mbe):
		return nil, &BodyError{Status: http.StatusRequestEntityTooLarge, Err: err}
	case errors.As(err, &ne) && ne.Timeout():
		return nil, &BodyError{Status: http.StatusRequestTimeout, Err: err}
	default:
		return nil, &BodyError{Status: http.StatusBadRequest, Err: err}
	}
}

// IsLoopbackAddr reports whether a listen address binds to loopback only:
// "localhost" or a loopback IP, with or without a port. An empty host (":8080")
// binds every interface and is not loopback.
func IsLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
