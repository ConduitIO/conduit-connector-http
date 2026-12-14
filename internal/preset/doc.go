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

// Package preset implements SIEM presets of the HTTP destination (security
// data connectors design, section 2a). A Preset fixes a receiver's request
// shape, batch limits, auth, response classification and ack meaning; the
// Writer drives it and maps the outcome onto the SDK's prefix contract.
//
// # Invariants
//
//   - Invariant 1: a record is reported written only when its preset's ack
//     condition holds for the request that carried it. AckAsync (Splunk
//     indexer acknowledgment) needs the confirmation poll to answer true; a
//     200 only queues the data.
//   - A partial failure at event N reports the events before N written only
//     through a confirmed ticket; without one they are sent again
//     (at-least-once, may duplicate). Event N fails with
//     http.preset.record_rejected. The SDK nacks every record from N on, so
//     the records after N follow the pipeline's DLQ policy with it.
//   - A response the preset cannot attribute to records fails the whole
//     request; it never marks a record written.
//   - A refusal of the request or configuration (bad token, wrong index,
//     acknowledgment disabled) fails with http.preset.config_rejected.
//
// # Relationships
//
// It uses internal/httpcore for the client, retry policy and coded errors,
// and is used by the connector's Destination when `preset` is set.
package preset
