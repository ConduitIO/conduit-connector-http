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

import "fmt"

// Stable error codes. Codes are API: callers and agents match on them, so a
// code is never renamed or reused.
const (
	// CodeConfigInvalid marks a configuration value that httpcore refuses.
	CodeConfigInvalid = "http.config.invalid"
	// CodeHostChanged marks a destination URL whose scheme, host or port is
	// not the configured one.
	CodeHostChanged = "http.destination.host_changed"
	// CodeMetadataEndpoint marks a request to a cloud metadata endpoint,
	// which is refused whatever the configuration says.
	CodeMetadataEndpoint = "http.destination.metadata_endpoint_refused"
	// CodeRedirect marks a 3xx response that was not followed.
	CodeRedirect = "http.destination.redirect"
	// CodeUnexpected2xx marks a 2xx that is not proof of durable handling.
	CodeUnexpected2xx = "http.destination.unexpected_2xx"
	// CodeHeaderInvalid marks a header name or value outside the HTTP grammar.
	CodeHeaderInvalid = "http.destination.header_invalid"
)

// Error is a coded, machine-actionable error: a stable Code, the failing
// configuration Path (may be empty) and a suggested Fix.
type Error struct {
	Code string
	Path string
	Msg  string
	Fix  string
	Err  error
}

// Error implements error. The text never contains secrets: callers put only
// non-secret detail in Msg.
func (e *Error) Error() string {
	s := e.Code
	if e.Path != "" {
		s += " (" + e.Path + ")"
	}
	s += ": " + e.Msg
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	if e.Fix != "" {
		s += ". Fix: " + e.Fix
	}
	return s
}

// Unwrap returns the underlying error, if any.
func (e *Error) Unwrap() error { return e.Err }

func configErrorf(path, fix, format string, args ...any) *Error {
	return &Error{Code: CodeConfigInvalid, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}
