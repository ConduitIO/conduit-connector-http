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
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Class is what the destination does with a response status.
type Class int

// The status classes.
const (
	// ClassDelivered: 200, 201, 204, or a 2xx the caller opted into.
	ClassDelivered Class = iota
	// ClassUnexpected2xx: a 2xx that is not proof of durable handling (202,
	// 206, ...). A failure unless the caller lists it in accept.
	ClassUnexpected2xx
	// ClassRedirect: 3xx. Never success for a delivery.
	ClassRedirect
	// ClassRetry: transient (408, 425, 429, 500, 502, 503, 504).
	ClassRetry
	// ClassPermanent: any other status. The record is not retried.
	ClassPermanent
)

// String implements fmt.Stringer.
func (c Class) String() string {
	switch c {
	case ClassDelivered:
		return "delivered"
	case ClassUnexpected2xx:
		return "unexpected_2xx"
	case ClassRedirect:
		return "redirect"
	case ClassRetry:
		return "retry"
	default:
		return "permanent"
	}
}

// ClassifyStatus is the one place a response status becomes a decision.
// accept lists 2xx statuses the operator declared as proof of handling.
//
// Invariants 1 and 3: only a status that means the receiver kept the data
// yields ClassDelivered; 202 "accepted, not processed" and redirects do not.
func ClassifyStatus(code int, accept []int) Class {
	switch {
	case code == http.StatusOK, code == http.StatusCreated, code == http.StatusNoContent:
		return ClassDelivered
	case code >= 200 && code < 300:
		for _, a := range accept {
			if a == code {
				return ClassDelivered
			}
		}
		return ClassUnexpected2xx
	case code >= 300 && code < 400:
		return ClassRedirect
	}
	switch code {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return ClassRetry
	}
	return ClassPermanent
}

// ValidateAcceptStatus refuses acceptStatus entries outside 2xx.
func ValidateAcceptStatus(accept []int) error {
	for _, a := range accept {
		if a < 200 || a > 299 {
			return configErrorf("acceptStatus", "list 2xx statuses only", "status %d is not a 2xx", a)
		}
	}
	return nil
}

// ParseRetryAfter parses a Retry-After value: a non-negative number of
// seconds or an HTTP-date. It returns the wait relative to now (never
// negative) and whether the value was valid. Absurd values are valid and
// large; RetryPolicy caps them by budget.
func ParseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 64)
	switch {
	case errors.Is(err, strconv.ErrRange): // all digits, too many of them
		return time.Duration(math.MaxInt64), true
	case err == nil:
		if n > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(n) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d, true
		}
		return 0, true
	}
	return 0, false
}

// RetryPolicy bounds retries by count and by total elapsed time.
type RetryPolicy struct {
	// MaxRetries is the number of retries after the first attempt.
	MaxRetries int
	// Budget is the longest the whole delivery, waits included, may take.
	Budget time.Duration
	// BaseDelay and MaxDelay shape the exponential backoff (default 200ms, 10s).
	BaseDelay, MaxDelay time.Duration
	// Jitter returns a value in [0,1) that scales the backoff down (full
	// jitter); nil means no jitter.
	Jitter func() float64
}

// Next returns how long to wait before retry number attempt (0 for the first
// retry), given the time already spent and an optional Retry-After. ok is
// false when the retry count or budget is exhausted; a Retry-After that does
// not fit in the remaining budget also ends retrying rather than being cut
// short, because retrying early would ignore the receiver's request.
func (p RetryPolicy) Next(attempt int, elapsed time.Duration, retryAfter time.Duration, hasRetryAfter bool) (time.Duration, bool) {
	if attempt >= p.MaxRetries {
		return 0, false
	}
	base, maxd := p.BaseDelay, p.MaxDelay
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	if maxd <= 0 {
		maxd = 10 * time.Second
	}
	d := base
	for i := 0; i < attempt && d < maxd; i++ {
		d *= 2
	}
	if d > maxd {
		d = maxd
	}
	if p.Jitter != nil {
		d = time.Duration(float64(d) * p.Jitter())
	}
	if hasRetryAfter && retryAfter > d {
		d = retryAfter
	}
	if elapsed < 0 || d < 0 || elapsed > p.Budget || d > p.Budget-elapsed {
		return 0, false
	}
	return d, true
}

// ValidateHeader checks a header name and value against the HTTP grammar:
// the name must be a token, the value may hold no control character other
// than horizontal tab, so a record-derived value cannot inject a header line.
func ValidateHeader(name, value string) error {
	if name == "" {
		return &Error{Code: CodeHeaderInvalid, Msg: "header name is empty", Fix: "name the header"}
	}
	for i := 0; i < len(name); i++ {
		if !isTokenChar(name[i]) {
			return &Error{Code: CodeHeaderInvalid, Msg: fmt.Sprintf("header name %q is not a valid token", name),
				Fix: "use letters, digits and !#$%&'*+-.^_`|~ only"}
		}
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return &Error{Code: CodeHeaderInvalid, Msg: fmt.Sprintf("value of header %q holds a control character", name),
				Fix: "remove CR, LF and other control characters from the value"}
		}
	}
	return nil
}

func isTokenChar(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	}
	return strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
}
