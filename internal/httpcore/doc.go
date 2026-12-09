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

// Package httpcore is the HTTP family core: the small set of building blocks
// that the http connector's webhook source and destination share, kept in one
// place so each has tests of its own.
//
// It provides four things:
//
//   - A server wrapper (Server) with read, write and idle timeouts, a header
//     size limit, optional TLS and mTLS, graceful shutdown, a bounded body
//     reader (ReadBody) and a per-source-IP limiter (IPLimiter).
//   - Request authentication (BearerAuth, BasicAuth, MTLSAuth, HMACVerifier).
//     Header-only modes run before a body is read; HMAC modes verify the raw
//     bytes. Failures carry a Reason and never the presented value.
//   - An outbound client (NewClient) with a timeout, no redirect following by
//     default, and a dialer that refuses cloud metadata endpoints; HostPin
//     confines a URL to the configured scheme, host and port.
//   - Status classification (ClassifyStatus), Retry-After parsing and a
//     bounded RetryPolicy.
//
// # Invariants
//
// The package does not touch records and never acknowledges anything; the
// data-integrity invariants are enforced by its callers. What it guarantees
// them:
//
//   - A request that fails authentication yields an *AuthError and no body
//     bytes beyond the ones the caller already read. Nothing here parses a
//     body (invariant 6: no silent coercion of unauthenticated input).
//   - ClassifyStatus treats a 2xx other than 200, 201 and 204, and every 3xx,
//     as "not proof of durable handling" unless the caller opts in, so a
//     destination never acks a record on a status that does not mean the
//     receiver kept it (invariants 1 and 3).
//   - RetryPolicy is bounded in attempts and in total time; an unbounded
//     Retry-After cannot stall a pipeline.
//
// # Relationships
//
// The source half (source_webhook.go) and the destination half
// (destination.go) of the connector's root package import this package. It
// has no dependency on the Conduit SDK, so it can be promoted to its own
// module when a second HTTP-family connector needs it.
package httpcore
