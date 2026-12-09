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

// Package httpcoretest signs requests the way the supported senders do, for
// tests of code built on httpcore. It is a test helper: nothing in the
// connector's runtime path imports it.
package httpcoretest

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
)

// Sign adds to h the headers a sender using cfg.Scheme and secret would send
// for body at time ts. id is the message id of the standard scheme.
func Sign(cfg httpcore.HMACConfig, secret string, h http.Header, body []byte, ts time.Time, id string) {
	unix := strconv.FormatInt(ts.Unix(), 10)
	key := []byte(secret)
	if cfg.Scheme == httpcore.SchemeStandard && strings.HasPrefix(secret, "whsec_") {
		if dec, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_")); err == nil {
			key = dec
		}
	}
	sum := func(prefix string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(prefix))
		m.Write(body)
		return m.Sum(nil)
	}
	switch cfg.Scheme {
	case httpcore.SchemeGitHub:
		h.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(sum("")))
	case httpcore.SchemeStripe:
		h.Set("Stripe-Signature", "t="+unix+",v1="+hex.EncodeToString(sum(unix+".")))
	case httpcore.SchemeSlack:
		h.Set("X-Slack-Request-Timestamp", unix)
		h.Set("X-Slack-Signature", "v0="+hex.EncodeToString(sum("v0:"+unix+":")))
	case httpcore.SchemeStandard:
		h.Set("webhook-id", id)
		h.Set("webhook-timestamp", unix)
		h.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(sum(id+"."+unix+".")))
	case httpcore.SchemeGenericSHA256:
		prefix := ""
		if cfg.TimestampHeader != "" {
			h.Set(cfg.TimestampHeader, unix)
			prefix = unix + "."
		}
		s := sum(prefix)
		enc := hex.EncodeToString(s)
		if cfg.Encoding == "base64" {
			enc = base64.StdEncoding.EncodeToString(s)
		}
		h.Set(cfg.Header, cfg.Prefix+enc)
	}
}
