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
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/cookiejar"
	"net/url"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/preset"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	presetNone       = "none"
	labelConnectorID = "connector_id"
	labelPreset      = "preset"
	labelMode        = "mode"
)

// Stable error codes of destination presets, raised by internal/preset.
const (
	CodePresetConfigRejected         = preset.CodeConfigRejected
	CodePresetResponseUnattributable = preset.CodeResponseUnattributable
	CodePresetRecordRejected         = preset.CodeRecordRejected
	CodePresetRecordUnsupported      = preset.CodeRecordUnsupported
	CodePresetAckTimeout             = preset.CodeAckTimeout
	CodePresetRetriesExhausted       = preset.CodeRetriesExhausted
)

// Metrics of presets (security data connectors design, "Observability"). The
// SDK has no connector metrics API, so they are registered on
// prometheus.DefaultRegisterer, as the kafka connector does: a built-in copy
// would appear on the engine's /metrics, a standalone process is not scraped.
// Until the engine shows the ack mode in pipeline status, the log line at Open
// is the signal every deployment gets.
var (
	metricAckMode = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "conduit_http_preset_ack_mode",
		Help: "1 for the ack mode an open HTTP destination preset uses (durable, acknowledged-async or accepted).",
	}, []string{labelConnectorID, labelPreset, labelMode})
	metricAckTimeouts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "conduit_http_ack_timeouts_total",
		Help: "Preset requests not confirmed within the ack timeout and sent again.",
	}, []string{labelConnectorID, labelPreset})
)

func forgetAckMode(connectorID, name string) {
	metricAckMode.DeletePartialMatch(prometheus.Labels{labelConnectorID: connectorID, labelPreset: name})
}

// validatePreset checks the settings a preset fixes, so a pipeline never runs
// with a setting the preset silently ignores.
func (c *DestinationConfig) validatePreset(hdr http.Header) []error {
	if c.Preset == presetNone || c.Preset == "" {
		if c.AuthToken != "" {
			return []error{destErr(httpcore.CodeConfigInvalid, "auth.token", "set preset, or send the token with headers",
				"auth.token is used only by a preset")}
		}
		return nil
	}
	var errs []error
	refuse := func(path, format string, args ...any) {
		errs = append(errs, destErr(httpcore.CodeConfigInvalid, path,
			fmt.Sprintf("remove %s: preset %s fixes it", path, c.Preset), format, args...))
	}
	if c.hasURLTemplate() {
		refuse("url", "a preset sends to a fixed url; the url cannot be a template")
	} else if u, err := url.Parse(c.URL); err != nil || u.RawQuery != "" || u.Fragment != "" {
		refuse("url", "a preset url is scheme, host, port and an optional path prefix, with no query or fragment")
	}
	if c.Method != http.MethodPost {
		refuse("method", "preset %s sends POST, not %s", c.Preset, c.Method)
	}
	if c.BatchMode != batchNone {
		refuse("batchMode", "preset %s encodes its own batches", c.Preset)
	}
	if len(c.AcceptStatus) > 0 {
		refuse("acceptStatus", "preset %s classifies responses itself", c.Preset)
	}
	if c.FollowRedirects {
		refuse("followRedirects", "a redirect is never success for a preset")
	}
	if c.LegacyStatusHandling {
		refuse("legacyStatusHandling", "preset %s classifies responses itself", c.Preset)
	}
	if len(c.Params) > 0 {
		refuse("params", "preset %s builds its own url", c.Preset)
	}
	if hdr.Get("Authorization") != "" {
		refuse("headers", "set the token with auth.token, not an Authorization header")
	}
	if c.AuthToken == "" {
		errs = append(errs, destErr(httpcore.CodeConfigInvalid, "auth.token", "set the receiver's token",
			"preset %s needs auth.token", c.Preset))
	}
	if c.SplunkAckTimeout <= 0 || c.SplunkAckPollInterval <= 0 {
		errs = append(errs, destErr(httpcore.CodeConfigInvalid, "splunk.ack.timeout", "use positive durations",
			"splunk.ack.timeout and splunk.ack.pollInterval must be positive"))
	}
	return errs
}

func (d *Destination) openPreset(ctx context.Context, pin *httpcore.HostPin) error {
	if d.config.Preset != preset.NameSplunkHEC {
		return destErr(preset.CodeUnknown, "preset", "use none or splunk-hec", "unknown preset %q", d.config.Preset)
	}
	p, err := preset.NewSplunk(preset.SplunkConfig{
		BaseURL: d.config.URL, Token: d.config.AuthToken, Ack: d.config.SplunkAck,
		Index: d.config.SplunkIndex, Source: d.config.SplunkSource,
		Sourcetype: d.config.SplunkSourcetype, Host: d.config.SplunkHost,
	})
	if err != nil {
		return err
	}
	u, err := url.Parse(d.config.URL)
	if err != nil {
		return fmt.Errorf("parsing url: %w", err)
	}
	if err := pin.Check(u); err != nil {
		return err
	}
	client := httpcore.NewClient(httpcore.ClientConfig{Timeout: d.config.RequestTimeout, Pin: pin})
	// Indexer acknowledgment behind a load balancer needs every request of a
	// channel to reach the same node; load balancers pin a client with a
	// cookie, which a client without a jar drops. The jar is per destination
	// and in memory.
	client.Jar, _ = cookiejar.New(nil)
	d.connectorID = sdk.ConnectorIDFromContext(ctx)
	if d.connectorID == "" {
		d.connectorID = testConnectorID
	}
	name := p.Name()
	timeouts := metricAckTimeouts.WithLabelValues(d.connectorID, name)
	d.pw = preset.NewWriter(preset.WriterConfig{
		Preset: p, Client: client,
		Retry: httpcore.RetryPolicy{MaxRetries: d.config.MaxRetries, Budget: d.config.RetryBudget,
			Jitter: func() float64 { return 0.5 + rand.Float64()/2 }}, //nolint:gosec // backoff jitter, not security
		AckTimeout: d.config.SplunkAckTimeout, PollInterval: d.config.SplunkAckPollInterval,
		MaxResends: d.config.MaxRetries, OnAckTimeout: timeouts.Inc,
	})

	class := p.AckClass()
	forgetAckMode(d.connectorID, name)
	metricAckMode.WithLabelValues(d.connectorID, name, string(class)).Set(1)
	logEv := sdk.Logger(ctx).Info()
	msg := "preset ack mode: a record is written when its request's HEC ack id reports true (indexer acknowledgment)"
	if class == preset.AckAccepted {
		// Decision D3: the operator named this mode; say what it costs.
		logEv = sdk.Logger(ctx).Warn()
		msg = "preset ack mode: accepted (named by splunk.ack). A record is written when HEC answers 200, which means " +
			"HEC queued it, not that it was indexed: records can be lost if Splunk fails before indexing them"
	}
	logEv.Str("preset", name).Str("ack_mode", string(class)).Str("channel", p.Channel()).Msg(msg)

	if d.config.ValidateConnection {
		if err := p.Check(ctx, client); err != nil {
			return err
		}
	}
	return nil
}
