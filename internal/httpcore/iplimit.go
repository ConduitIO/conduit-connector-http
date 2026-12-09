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
	"net"
	"net/http"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// IPLimiter is a per-source-IP token bucket with a bounded table. It limits
// how much of the source's capacity one address can spend; it is a
// mitigation, not authentication (the address is whatever the TCP peer is,
// so behind a proxy every request shares the proxy's address).
type IPLimiter struct {
	rps     rate.Limit
	burst   int
	maxKeys int
	now     func() time.Time

	mu      sync.Mutex
	entries map[string]*ipEntry
}

type ipEntry struct {
	lim  *rate.Limiter
	seen time.Time
}

// NewIPLimiter allows rps requests per second per address with the given
// burst, tracking at most maxKeys addresses (least recently seen evicted).
// rps <= 0 returns nil; a nil *IPLimiter allows everything.
func NewIPLimiter(rps float64, burst, maxKeys int) *IPLimiter {
	if rps <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	if maxKeys < 1 {
		maxKeys = 10000
	}
	return &IPLimiter{rps: rate.Limit(rps), burst: burst, maxKeys: maxKeys, now: time.Now, entries: map[string]*ipEntry{}}
}

// Allow reports whether the request's peer may proceed.
func (l *IPLimiter) Allow(r *http.Request) bool {
	if l == nil {
		return true
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.entries[host]
	if !ok {
		if len(l.entries) >= l.maxKeys {
			l.evictOldest()
		}
		e = &ipEntry{lim: rate.NewLimiter(l.rps, l.burst)}
		l.entries[host] = e
	}
	e.seen = now
	return e.lim.AllowN(now, 1)
}

func (l *IPLimiter) evictOldest() {
	var (
		oldest string
		at     time.Time
	)
	for k, e := range l.entries {
		if oldest == "" || e.seen.Before(at) {
			oldest, at = k, e.seen
		}
	}
	delete(l.entries, oldest)
}
