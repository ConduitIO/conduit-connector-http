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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

func req(authz string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	if authz != "" {
		r.Header.Set("Authorization", authz)
	}
	return r
}

func TestBearer(t *testing.T) {
	a, err := httpcore.NewBearer([]string{"old-token", "new-token"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		authz string
		want  httpcore.Reason
	}{
		{"Bearer old-token", ""},
		{"bearer new-token", ""},
		{"Bearer  new-token ", ""},
		{"", httpcore.ReasonMissing},
		{"Basic abc", httpcore.ReasonFormat},
		{"Bearer ", httpcore.ReasonFormat},
		{"Bearer nope", httpcore.ReasonMismatch},
		{"Bearer old-token-extra", httpcore.ReasonMismatch},
		{"Bearer old", httpcore.ReasonMismatch},
	}
	for _, tc := range tests {
		err := a.AuthenticateHeaders(req(tc.authz))
		if tc.want == "" {
			if err != nil {
				t.Errorf("%q: %v", tc.authz, err)
			}
			continue
		}
		wantReason(t, err, tc.want)
	}
	if _, err := httpcore.NewBearer(nil); err == nil {
		t.Error("no token must be refused")
	}
	if _, err := httpcore.NewBearer([]string{""}); err == nil {
		t.Error("empty token must be refused")
	}
}

func TestBasic(t *testing.T) {
	a, err := httpcore.NewBasic("user", "pw")
	if err != nil {
		t.Fatal(err)
	}
	r := req("")
	r.SetBasicAuth("user", "pw")
	if err := a.AuthenticateHeaders(r); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][2]string{{"user", "bad"}, {"bad", "pw"}, {"", ""}} {
		r := req("")
		r.SetBasicAuth(c[0], c[1])
		wantReason(t, a.AuthenticateHeaders(r), httpcore.ReasonMismatch)
	}
	wantReason(t, a.AuthenticateHeaders(req("")), httpcore.ReasonMissing)
	wantReason(t, a.AuthenticateHeaders(req("Basic !!!")), httpcore.ReasonFormat)
	if _, err := httpcore.NewBasic("u", ""); err == nil {
		t.Error("empty password must be refused")
	}
}

// pki writes a CA, a server certificate and a client certificate signed by it
// (and a client certificate from a different CA) under dir.
type pki struct {
	caFile, certFile, keyFile string
	good, rogue               tls.Certificate
	roots                     *x509.CertPool
}

func newPKI(t *testing.T) pki {
	t.Helper()
	dir := t.TempDir()
	mk := func(cn string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, isCA bool) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
		key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true, IsCA: isCA, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		}
		if isCA {
			tpl.KeyUsage |= x509.KeyUsageCertSign
		}
		parent, pk := tpl, key
		if ca != nil {
			parent, pk = ca, caKey
		}
		der, err := x509.CreateCertificate(rand.Reader, tpl, parent, &key.PublicKey, pk)
		if err != nil {
			t.Fatal(err)
		}
		c, _ := x509.ParseCertificate(der)
		return c, key, der
	}
	pemOf := func(typ string, der []byte) []byte { return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}) }
	keyPEM := func(k *ecdsa.PrivateKey) []byte {
		b, _ := x509.MarshalECPrivateKey(k)
		return pemOf("EC PRIVATE KEY", b)
	}
	ca, caKey, caDER := mk("ca", nil, nil, true)
	srv, srvKey, srvDER := mk("server", ca, caKey, false)
	cli, cliKey, cliDER := mk("client", ca, caKey, false)
	rogueCA, rogueKey, _ := mk("rogue-ca", nil, nil, true)
	_, rcKey, rcDER := mk("rogue-client", rogueCA, rogueKey, false)
	_, _ = srv, cli

	p := pki{caFile: filepath.Join(dir, "ca.pem"), certFile: filepath.Join(dir, "s.pem"), keyFile: filepath.Join(dir, "s.key"), roots: x509.NewCertPool()}
	for f, b := range map[string][]byte{p.caFile: pemOf("CERTIFICATE", caDER), p.certFile: pemOf("CERTIFICATE", srvDER), p.keyFile: keyPEM(srvKey)} {
		if err := os.WriteFile(f, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	p.roots.AddCert(ca)
	p.good, _ = tls.X509KeyPair(pemOf("CERTIFICATE", cliDER), keyPEM(cliKey))
	p.rogue, _ = tls.X509KeyPair(pemOf("CERTIFICATE", rcDER), keyPEM(rcKey))
	return p
}

func TestMTLS(t *testing.T) {
	p := newPKI(t)
	var auth httpcore.MTLSAuth
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := auth.AuthenticateHeaders(r); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	srv, err := httpcore.NewServer(httpcore.ServerConfig{
		Addr: "127.0.0.1:0",
		TLS:  &httpcore.TLSConfig{CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: p.caFile},
	}, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	url := "https://" + srv.Addr().String() + "/"

	do := func(certs []tls.Certificate) (int, error) {
		c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: p.roots, Certificates: certs, MinVersion: tls.VersionTLS12}}}
		defer c.CloseIdleConnections()
		resp, err := c.Get(url) //nolint:noctx // test
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, nil
	}
	if code, err := do([]tls.Certificate{p.good}); err != nil || code != 200 {
		t.Fatalf("good client cert: %d %v", code, err)
	}
	// Without a certificate, or with one from another CA, the handshake itself fails.
	if _, err := do(nil); err == nil {
		t.Fatal("no client certificate was accepted")
	}
	if _, err := do([]tls.Certificate{p.rogue}); err == nil {
		t.Fatal("a certificate from another CA was accepted")
	}
	// And without TLS state the authenticator refuses on its own.
	wantReason(t, auth.AuthenticateHeaders(req("")), httpcore.ReasonMissing)
}

func TestLoadTLSRefusals(t *testing.T) {
	p := newPKI(t)
	for name, c := range map[string]httpcore.TLSConfig{
		"no key":     {CertFile: p.certFile},
		"bad pair":   {CertFile: p.caFile, KeyFile: p.keyFile},
		"missing CA": {CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: "/nonexistent"},
		"junk CA":    {CertFile: p.certFile, KeyFile: p.keyFile, ClientCAFile: p.keyFile},
	} {
		if _, err := httpcore.LoadTLS(c); err == nil {
			t.Errorf("%s: want error", name)
		} else if ce, ok := err.(*httpcore.Error); !ok || ce.Code != httpcore.CodeConfigInvalid || ce.Fix == "" { //nolint:errorlint // test
			t.Errorf("%s: want coded error, got %v", name, err)
		}
	}
}
