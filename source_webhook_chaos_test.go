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
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	chaosEnvChild = "WEBHOOK_CHAOS_CHILD"
	chaosEnvDir   = "WEBHOOK_CHAOS_DIR"
	chaosEnvStuck = "WEBHOOK_CHAOS_STUCK"
)

// TestWebhookChaosChild is not a test. It is the connector process that
// TestWebhook_SIGKILLBetweenReceiveAndAck starts and kills: a webhook source
// with a destination that appends the request index to downstream.log (fsync)
// before acking, and that never handles records whose index is a multiple of 3
// when the "stuck" mode is on (a pipeline stuck between receive and ack).
func TestWebhookChaosChild(t *testing.T) {
	if os.Getenv(chaosEnvChild) != "1" {
		t.Skip("only runs as a child of the SIGKILL test")
	}
	dir := os.Getenv(chaosEnvDir)
	stuck := os.Getenv(chaosEnvStuck) == "1"
	h := newHarness(t, map[string]string{"ackTimeout": "6s", "shutdownGrace": "1s"})
	log, err := os.OpenFile(filepath.Join(dir, "downstream.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // test: dir is a t.TempDir() passed by the parent
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("ADDR " + h.inner.webhook.Addr())
	for {
		rec, err := h.src.Read(context.Background())
		if err != nil {
			return
		}
		idx, _ := strconv.Atoi(strings.TrimPrefix(string(rec.Payload.After.Bytes()), "event-"))
		if stuck && idx%3 == 0 {
			continue // received, never handled, never acked
		}
		time.Sleep(time.Duration(idx%5) * 3 * time.Millisecond)
		// The destination's durable write comes first, then the ack.
		fmt.Fprintf(log, "%d\n", idx)
		_ = log.Sync()
		if err := h.src.Ack(context.Background(), rec.Position); err != nil {
			t.Error(err)
			return
		}
	}
}

func startChaosChild(t *testing.T, dir string, stuck bool) (*exec.Cmd, string) {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestWebhookChaosChild$", "-test.count=1") //nolint:gosec // re-executes this test binary
	cmd.Env = append(os.Environ(), chaosEnvChild+"=1", chaosEnvDir+"="+dir, chaosEnvStuck+"="+map[bool]string{true: "1", false: "0"}[stuck])
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })
	addr := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if a, ok := strings.CutPrefix(sc.Text(), "ADDR "); ok {
				addr <- a
			}
		}
	}()
	select {
	case a := <-addr:
		return cmd, a
	case <-time.After(20 * time.Second):
		t.Fatal("chaos child did not start")
		return nil, ""
	}
}

func chaosSend(addr string, idx int) result {
	body := "event-" + strconv.Itoa(idx)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+addr+"/", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	c := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := c.Do(req)
	if err != nil {
		return result{err: err, at: time.Now()}
	}
	defer resp.Body.Close()
	return result{status: resp.StatusCode, at: time.Now()}
}

func downstreamCounts(t *testing.T, dir string) map[int]int {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "downstream.log"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	counts := map[int]int{}
	for _, l := range strings.Fields(string(b)) {
		i, _ := strconv.Atoi(l)
		counts[i]++
	}
	return counts
}

// TestWebhook_SIGKILLBetweenReceiveAndAck kills the connector process (SIGKILL,
// no cleanup) while requests are in flight, some received but never handled.
// It checks the two halves of invariant 1 for a webhook source:
//
//   - no sender hears a 2xx for a record that was not acked downstream (the
//     stuck records' senders hear a broken connection, never a 2xx), and every
//     2xx request is present downstream;
//   - after the restart, senders retry the requests that got no 2xx and
//     everything arrives; the requests that did get a 2xx are not resent and
//     appear exactly once, so the only duplicates are keyed retries of
//     requests that never got a 2xx (at-least-once).
func TestWebhook_SIGKILLBetweenReceiveAndAck(t *testing.T) { //nolint:gocyclo // one scenario, many assertions
	dir := t.TempDir()
	const n = 60
	cmd, addr := startChaosChild(t, dir, true)

	var mu sync.Mutex
	results := make([]result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := chaosSend(addr, i)
			mu.Lock()
			results[i] = r
			mu.Unlock()
		}(i)
	}

	// Wait until some requests have been answered 2xx while the stuck ones are
	// still waiting, then kill the process.
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		ok := 0
		for _, r := range results {
			if is2xx(r) {
				ok++
			}
		}
		mu.Unlock()
		if ok >= 10 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no request was answered 2xx before the deadline")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_, _ = cmd.Process.Wait()
	wg.Wait()

	down := downstreamCounts(t, dir)
	got2xx, noAnswer := 0, 0
	for i, r := range results {
		switch {
		case is2xx(r):
			got2xx++
			if i%3 == 0 {
				t.Fatalf("request %d was never handled downstream but the sender heard %d", i, r.status)
			}
			if down[i] != 1 {
				t.Fatalf("request %d got %d but is present downstream %d times", i, r.status, down[i])
			}
		default:
			noAnswer++
		}
	}
	if got2xx < 10 || noAnswer < n/3 {
		t.Fatalf("test is not meaningful: %d requests got 2xx and %d did not (stuck ones are %d)", got2xx, noAnswer, n/3)
	}

	// Restart with a healthy pipeline; the senders retry what got no 2xx.
	_, addr2 := startChaosChild(t, dir, false)
	for i, r := range results {
		if is2xx(r) {
			continue
		}
		if retry := chaosSend(addr2, i); !is2xx(retry) {
			t.Fatalf("retry of request %d got %+v", i, retry)
		}
	}
	down = downstreamCounts(t, dir)
	for i, r := range results {
		switch {
		case down[i] == 0:
			t.Fatalf("request %d is missing downstream after its retry", i)
		case is2xx(r) && down[i] != 1:
			t.Fatalf("request %d was acked to its sender and appears %d times downstream", i, down[i])
		case down[i] > 2:
			t.Fatalf("request %d appears %d times", i, down[i])
		}
	}
}
