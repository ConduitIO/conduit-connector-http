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
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

func TestClient_DoesNotFollowRedirectsByDefault(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/final", http.StatusPermanentRedirect)
			return
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	resp, err := httpcore.NewClient(httpcore.ClientConfig{}).Post(srv.URL+"/moved", "text/plain", nil) //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPermanentRedirect || hits != 1 {
		t.Fatalf("status %d, hits %d: the redirect must be returned, not followed", resp.StatusCode, hits)
	}
	if got := httpcore.ClassifyStatus(resp.StatusCode, nil); got != httpcore.ClassRedirect {
		t.Fatalf("class %v", got)
	}
}

func TestClient_FollowedRedirectsAreHostPinned(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer other.Close()
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, srvURL+"/ok", http.StatusFound)
		case "/away":
			http.Redirect(w, r, other.URL+"/ok", http.StatusFound)
		default:
			w.WriteHeader(200)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL
	pin, err := httpcore.NewHostPin(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := httpcore.NewClient(httpcore.ClientConfig{FollowRedirects: true, Pin: pin})
	resp, err := c.Get(srv.URL + "/same") //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("same-host redirect: %d", resp.StatusCode)
	}
	if resp, err := c.Get(srv.URL + "/away"); err == nil { //nolint:noctx // test
		resp.Body.Close()
		t.Fatal("a redirect to another host was followed")
	} else {
		var ce *httpcore.Error
		if !errors.As(err, &ce) || ce.Code != httpcore.CodeHostChanged {
			t.Fatalf("want host_changed, got %v", err)
		}
	}
}

func TestClient_Timeout(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-block }))
	defer srv.Close()
	defer close(block)
	c := httpcore.NewClient(httpcore.ClientConfig{Timeout: 100 * time.Millisecond})
	start := time.Now()
	resp, err := c.Get(srv.URL) //nolint:noctx // test
	if err == nil {
		resp.Body.Close()
		t.Fatal("a receiver that never answers must time out")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
}

func TestClient_RefusesMetadataAtDial(t *testing.T) {
	c := httpcore.NewClient(httpcore.ClientConfig{Timeout: 2 * time.Second})
	for _, u := range []string{"http://169.254.169.254/latest/meta-data/", "http://[fd00:ec2::254]/", "http://[::ffff:169.254.169.254]/"} {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		resp, err := c.Do(req)
		cancel()
		if err == nil {
			resp.Body.Close()
			t.Fatalf("%s: connected", u)
		}
		var ce *httpcore.Error
		if !errors.As(err, &ce) || ce.Code != httpcore.CodeMetadataEndpoint {
			t.Fatalf("%s: want metadata_endpoint_refused, got %v", u, err)
		}
	}
}

func TestCheckEndpoint(t *testing.T) {
	for host, refused := range map[string]bool{
		"169.254.169.254": true, "169.254.0.1": true, "fd00:ec2::254": true, "[fd00:ec2::254]": true,
		"::ffff:169.254.169.254": true, "metadata.google.internal": true, "Metadata.Google.Internal.": true,
		"example.com": false, "10.0.0.1": false, "127.0.0.1": false, "fd00:ec3::1": false, "169.255.0.1": false,
	} {
		err := httpcore.CheckEndpoint(host)
		if (err != nil) != refused {
			t.Errorf("%q: refused=%v want %v", host, err != nil, refused)
		}
	}
}

func TestHostPin(t *testing.T) {
	pin, err := httpcore.NewHostPin("https://API.example.com/hooks", nil)
	if err != nil {
		t.Fatal(err)
	}
	for u, ok := range map[string]bool{
		"https://api.example.com/other?x=1":  true,
		"https://api.example.com:443/other":  true,
		"https://api.example.com:8443/other": false,
		"http://api.example.com/other":       false,
		"https://evil.example.com/hooks":     false,
		"https://api.example.com.evil.io/x":  false,
		"https://169.254.169.254/latest":     false,
		"https://user@api.example.com/x":     true, // userinfo does not change the host
		"https://api.example.com@evil.com/x": false,
		"https://metadata.google.internal/x": false,
	} {
		pu, _ := url.Parse(u)
		err := pin.Check(pu)
		if (err == nil) != ok {
			t.Errorf("%s: ok=%v err=%v", u, err == nil, err)
		}
	}
	// Narrowing with allowHosts.
	if _, err := httpcore.NewHostPin("https://api.example.com/", []string{"other.example.com"}); err == nil {
		t.Error("base host outside allowHosts must be refused")
	}
	if _, err := httpcore.NewHostPin("https://api.example.com/", []string{"API.example.com"}); err != nil {
		t.Error(err)
	}
	for _, bad := range []string{"", "ftp://x/", "/relative", "http://169.254.169.254/"} {
		if _, err := httpcore.NewHostPin(bad, nil); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
	// Credentials in a rejected URL never reach the message.
	_, err = httpcore.NewHostPin("ftp://user:hunter2@x/", nil)
	if err == nil || contains(err.Error(), "hunter2") {
		t.Errorf("secret leaked or no error: %v", err)
	}
}
