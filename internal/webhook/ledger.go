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

package webhook

import (
	"container/list"
	"sync"
	"time"
)

// entry is one request's claim on the ledger: the records it carries and the
// acknowledgements still owed. The ledger holds it from enqueue until every
// record is acknowledged (acked) or the source is torn down (abandoned).
type entry struct {
	key      string
	bodyHash [32]byte
	bytes    int64
	records  int

	// remaining, acked and closed are guarded by Source.mu.
	remaining int
	acked     bool
	closed    bool
	// done is closed exactly once, when the entry is acked or abandoned.
	done chan struct{}
}

// ackedCache remembers idempotency keys whose records were acknowledged, with
// the hash of the body that was acknowledged. Bounded by count (LRU) and age.
// It is in memory only: a restart forgets it, which can produce one keyed
// duplicate after a restart and never a drop.
type ackedCache struct {
	window  time.Duration
	maxKeys int
	ll      *list.List
	items   map[string]*list.Element
}

type cacheItem struct {
	key  string
	hash [32]byte
	at   time.Time
}

func newAckedCache(window time.Duration, maxKeys int) *ackedCache {
	return &ackedCache{window: window, maxKeys: maxKeys, ll: list.New(), items: map[string]*list.Element{}}
}

func (c *ackedCache) put(key string, hash [32]byte, now time.Time) {
	if c.window <= 0 {
		return
	}
	if el, ok := c.items[key]; ok {
		el.Value = cacheItem{key, hash, now}
		c.ll.MoveToFront(el)
		return
	}
	c.items[key] = c.ll.PushFront(cacheItem{key, hash, now})
	for c.ll.Len() > c.maxKeys {
		c.remove(c.ll.Back())
	}
}

// get returns the stored hash for key when it is still inside the window.
func (c *ackedCache) get(key string, now time.Time) ([32]byte, bool) {
	el, ok := c.items[key]
	if !ok {
		return [32]byte{}, false
	}
	it := el.Value.(cacheItem) //nolint:forcetypeassert // only cacheItem is stored
	if now.Sub(it.at) > c.window {
		c.remove(el)
		return [32]byte{}, false
	}
	c.ll.MoveToFront(el)
	return it.hash, true
}

func (c *ackedCache) remove(el *list.Element) {
	delete(c.items, el.Value.(cacheItem).key) //nolint:forcetypeassert // only cacheItem is stored
	c.ll.Remove(el)
}

// counters is a small labelled counter set (answers by terminal status and
// reason, coalesced requests, replays). SDK v0.14 gives connectors no metrics
// registry, so these are readable through Source.Stats and logged at
// Teardown; exporting them is left to the SDK upgrade.
type counters struct {
	mu sync.Mutex
	m  map[string]int64
}

func (c *counters) inc(label string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]int64{}
	}
	c.m[label]++
}

func (c *counters) snapshot() map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int64, len(c.m))
	for k, v := range c.m {
		out[k] = v
	}
	return out
}
