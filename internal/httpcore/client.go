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
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// DefaultRequestTimeout bounds a whole outbound request, including reading the
// response headers and body.
const DefaultRequestTimeout = 30 * time.Second

// ClientConfig configures NewClient.
type ClientConfig struct {
	// Timeout bounds one request end to end; zero takes DefaultRequestTimeout.
	Timeout time.Duration
	// FollowRedirects follows up to 10 redirects, each subject to Pin. Off by
	// default: a redirect on a POST is not success.
	FollowRedirects bool
	// Pin, when set, is applied to every redirect target.
	Pin *HostPin
}

// NewClient returns an outbound client with a timeout, explicit transport
// limits, and a dialer that refuses cloud metadata addresses after DNS
// resolution (so a hostname that resolves to one is refused too).
//
// Proxies: the transport honors the proxy environment variables. The dial
// check then sees the proxy's address, not the target's; the literal host
// check in HostPin still applies to the URL.
func NewClient(cfg ClientConfig) *http.Client {
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultRequestTimeout
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: refuseMetadataDial}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	c := &http.Client{Transport: tr, Timeout: timeout}
	if cfg.FollowRedirects {
		c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("stopped after %d redirects", len(via))
			}
			if cfg.Pin != nil {
				return cfg.Pin.Check(req.URL)
			}
			return nil
		}
	} else {
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return c
}

// metadataPrefixes are the address ranges refused whatever the configuration
// says, mirroring the engine's connegress rule for built-in connectors.
var metadataPrefixes = []netip.Prefix{
	netip.MustParsePrefix("169.254.0.0/16"), // IPv4 link-local, incl. 169.254.169.254
	netip.MustParsePrefix("fd00:ec2::/32"),  // AWS IPv6 metadata
}

const metadataHostname = "metadata.google.internal"

// CheckEndpoint refuses a host (a name or a literal IP, without a port) that
// is a cloud metadata endpoint.
func CheckEndpoint(host string) error {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == metadataHostname {
		return metadataErr(host)
	}
	if addr, err := netip.ParseAddr(strings.Trim(h, "[]")); err == nil {
		addr = addr.Unmap()
		for _, p := range metadataPrefixes {
			if p.Contains(addr.WithZone("")) {
				return metadataErr(host)
			}
		}
	}
	return nil
}

func metadataErr(host string) *Error {
	return &Error{Code: CodeMetadataEndpoint, Msg: fmt.Sprintf("%q is a cloud metadata endpoint", host),
		Fix: "point the url at the receiver, not at an instance metadata service"}
}

// refuseMetadataDial runs on the resolved address, just before connect.
func refuseMetadataDial(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	return CheckEndpoint(host)
}

// HostPin confines URLs to one scheme, host and port. The URL template may
// vary the path and the query only.
type HostPin struct {
	scheme string
	host   string // lower case, with the port always present
	allow  map[string]bool
}

// NewHostPin pins to base's scheme, host and port. A non-empty allowHosts
// narrows further: base's host (name only, no port) must be in it.
func NewHostPin(base string, allowHosts []string) (*HostPin, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, configErrorf("url", "use an absolute http or https URL", "cannot pin host of %q", redact(base))
	}
	if err := CheckEndpoint(u.Hostname()); err != nil {
		return nil, err
	}
	p := &HostPin{scheme: u.Scheme, host: hostPort(u)}
	if len(allowHosts) > 0 {
		p.allow = map[string]bool{}
		for _, h := range allowHosts {
			p.allow[strings.ToLower(h)] = true
		}
		if !p.allow[strings.ToLower(u.Hostname())] {
			return nil, configErrorf("allowHosts", "add the url's host to allowHosts or change the url",
				"the url's host %q is not in allowHosts", u.Hostname())
		}
	}
	return p, nil
}

// Check returns an *Error with CodeHostChanged when u's scheme, host or port
// differ from the pin, and CodeMetadataEndpoint for a metadata endpoint.
func (p *HostPin) Check(u *url.URL) error {
	if err := CheckEndpoint(u.Hostname()); err != nil {
		return err
	}
	if u.Scheme != p.scheme || hostPort(u) != p.host {
		return &Error{Code: CodeHostChanged,
			Msg: fmt.Sprintf("url resolves to %s://%s, configured %s://%s", u.Scheme, hostPort(u), p.scheme, p.host),
			Fix: "the url template may vary the path and query only"}
	}
	return nil
}

func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

// redact keeps userinfo out of error text.
func redact(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.User != nil {
		u.User = url.User("redacted")
		return u.String()
	}
	return raw
}
