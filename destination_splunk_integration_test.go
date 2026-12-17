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

// Integration tests of the splunk-hec preset against Splunk Enterprise in a
// container (test/splunk/docker-compose.yml, `make test-splunk`). They skip
// unless SPLUNK_HEC_URL, SPLUNK_MGMT_URL and SPLUNK_PASSWORD are set.

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-http/internal/httpcore"
	"github.com/conduitio-labs/conduit-connector-http/internal/preset"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Tokens the tests create in the local container (fixed GUIDs, so a rerun
// finds them). Not credentials of any real system.
const (
	itTokenAck   = "c0d01700-0000-4000-8000-00000000a001" //nolint:gosec // test token, local container
	itTokenNoAck = "c0d01700-0000-4000-8000-00000000a002" //nolint:gosec // test token, local container
)

type splunkIT struct {
	hec, mgmt, password string
	admin               *http.Client
}

func splunkEnv(t *testing.T) *splunkIT {
	t.Helper()
	s := &splunkIT{hec: os.Getenv("SPLUNK_HEC_URL"), mgmt: os.Getenv("SPLUNK_MGMT_URL"), password: os.Getenv("SPLUNK_PASSWORD")}
	if s.hec == "" || s.mgmt == "" || s.password == "" {
		t.Skip("SPLUNK_HEC_URL, SPLUNK_MGMT_URL and SPLUNK_PASSWORD are not set (make test-splunk)")
	}
	s.admin = &http.Client{Timeout: 2 * time.Minute, Transport: &http.Transport{
		// The container's management port has a self-signed certificate.
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test against a local container
		// Every request opens its own connection. The search is a POST, which Go
		// does not retry, and splunkd closes an idle management connection; the
		// kill test sits idle on one for ~17s while it redelivers, then the next
		// search met a closed connection and failed with EOF.
		DisableKeepAlives: true,
	}}
	s.ensureToken(t, "conduit-it-ack", itTokenAck, true)
	s.ensureToken(t, "conduit-it-noack", itTokenNoAck, false)
	return s
}

func (s *splunkIT) do(t *testing.T, path string, form url.Values) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, s.mgmt+path, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("admin", s.password)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.admin.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func (s *splunkIT) ensureToken(t *testing.T, name, token string, ack bool) {
	t.Helper()
	useACK := "0"
	if ack {
		useACK = "1"
	}
	status, body := s.do(t, "/services/data/inputs/http", url.Values{
		"name": {name}, "token": {token}, "useACK": {useACK}, "index": {"main"}, "indexes": {"main"},
	})
	if status != http.StatusCreated && status != http.StatusConflict {
		t.Fatalf("creating token %s: %d %s", name, status, body)
	}
}

// counts returns how often each n of run is indexed.
func (s *splunkIT) counts(t *testing.T, run string) map[int]int {
	t.Helper()
	status, body := s.do(t, "/services/search/jobs/export", url.Values{
		"search":        {fmt.Sprintf("search index=main run=%q | stats count by n", run)},
		"output_mode":   {"csv"},
		"earliest_time": {"-24h"},
	})
	if status != http.StatusOK {
		t.Fatalf("search: %d %s", status, body)
	}
	rows, err := csv.NewReader(strings.NewReader(string(body))).ReadAll()
	if err != nil {
		t.Fatalf("search csv: %v: %s", err, body)
	}
	out := map[int]int{}
	for i, r := range rows {
		if i == 0 || len(r) < 2 {
			continue
		}
		n, err1 := strconv.Atoi(r[0])
		c, err2 := strconv.Atoi(r[1])
		if err1 != nil || err2 != nil {
			t.Fatalf("search row %v", r)
		}
		out[n] = c
	}
	return out
}

// waitFor polls the search until ok holds or two minutes pass.
func (s *splunkIT) waitFor(t *testing.T, run string, what string, ok func(map[int]int) bool) map[int]int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		c := s.counts(t, run)
		if ok(c) {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true after 2m; indexed %d distinct records", what, len(c))
		}
		time.Sleep(2 * time.Second)
	}
}

func itRecords(run string, from, to int) []opencdc.Record {
	out := make([]opencdc.Record, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, opencdc.Record{
			Position:  opencdc.Position(strconv.Itoa(i)),
			Operation: opencdc.OperationCreate,
			Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf(`{"run":%q,"n":%d}`, run, i))},
		})
	}
	return out
}

func itRun() string { return fmt.Sprintf("it%d%04d", time.Now().UnixNano(), rand.IntN(10000)) } //nolint:gosec // test id

func (s *splunkIT) open(t *testing.T, cfg map[string]string) (*Destination, error) {
	t.Helper()
	all := map[string]string{"url": s.hec, "preset": "splunk-hec", "auth.token": itTokenAck, "validateConnection": "true",
		"splunk.ack.pollInterval": "200ms", "splunk.ack.timeout": "60s"}
	for k, v := range cfg {
		all[k] = v
	}
	d := &Destination{}
	ctx := context.Background()
	if err := sdkParse(ctx, all, d); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = d.Teardown(ctx) })
	return d, d.Open(ctx)
}

func wantPresetCode(t *testing.T, err error, code string) {
	t.Helper()
	var herr *httpcore.Error
	if !errors.As(err, &herr) || herr.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

// P1: a write is reported only after the ack ids of its requests are true, and
// every reported record is indexed.
func TestSplunkIntegration_IndexerAck(t *testing.T) {
	s := splunkEnv(t)
	d, err := s.open(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	run := itRun()
	n, err := d.Write(context.Background(), itRecords(run, 0, 2500)) // three requests: 1000, 1000, 500
	if err != nil || n != 2500 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if st := d.pw.Stats(); st.Requests != 3 {
		t.Fatalf("requests %d", st.Requests)
	}
	s.waitFor(t, run, "all 2500 indexed", func(c map[int]int) bool { return len(c) == 2500 })
}

// P9 and the decision on #114: record 2 is refused (blank event, code 13).
// The 400 carries an ack id; records 0 and 1 are written once it reports
// true. Records 3 to 5 were not taken by that request: the destination sends
// them again and confirms them before Write returns (2, record_rejected), so
// they are indexed without any redelivery, although the SDK nacks them.
func TestSplunkIntegration_PartialFailure(t *testing.T) {
	s := splunkEnv(t)
	d, err := s.open(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	run := itRun()
	recs := itRecords(run, 0, 6)
	recs[2].Payload.After = opencdc.RawData(`"   "`)
	n, err := d.Write(context.Background(), recs)
	if n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	wantPresetCode(t, err, preset.CodeRecordRejected)
	// Indexed without any redelivery: Write already returned an error.
	c := s.waitFor(t, run, "records 0, 1, 3, 4, 5 indexed", func(c map[int]int) bool {
		return c[0] == 1 && c[1] == 1 && c[3] == 1 && c[4] == 1 && c[5] == 1
	})
	if c[2] != 0 {
		t.Fatalf("the refused record was indexed: %v", c)
	}
	if !strings.Contains(err.Error(), "vendor code 13") || !strings.Contains(err.Error(), "3 of the 3 records after it") {
		t.Fatalf("error does not carry the HEC code and the confirmed count: %v", err)
	}
}

func TestSplunkIntegration_ConfigErrors(t *testing.T) {
	s := splunkEnv(t)
	t.Run("unknown token at Open", func(t *testing.T) {
		_, err := s.open(t, map[string]string{"auth.token": "c0d01700-0000-4000-8000-0000000fffff"}) //nolint:gosec // unknown on purpose
		wantPresetCode(t, err, preset.CodeConfigRejected)
	})
	t.Run("token without indexer ack at Open", func(t *testing.T) {
		_, err := s.open(t, map[string]string{"auth.token": itTokenNoAck})
		wantPresetCode(t, err, preset.CodeConfigRejected)
	})
	t.Run("token without indexer ack at Write", func(t *testing.T) {
		d, err := s.open(t, map[string]string{"auth.token": itTokenNoAck, "validateConnection": "false"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := d.Write(context.Background(), itRecords(itRun(), 0, 3))
		if n != 0 {
			t.Fatalf("n=%d", n)
		}
		wantPresetCode(t, err, preset.CodeConfigRejected)
	})
	t.Run("index the token may not write", func(t *testing.T) {
		d, err := s.open(t, map[string]string{"splunk.index": "nosuchindex"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := d.Write(context.Background(), itRecords(itRun(), 0, 3))
		if n != 0 {
			t.Fatalf("n=%d", n)
		}
		wantPresetCode(t, err, preset.CodeConfigRejected)
	})
	t.Run("accepted mode, named, with a token without indexer ack", func(t *testing.T) {
		d, err := s.open(t, map[string]string{"auth.token": itTokenNoAck, "splunk.ack": "accepted"})
		if err != nil {
			t.Fatal(err)
		}
		run := itRun()
		n, err := d.Write(context.Background(), itRecords(run, 0, 3))
		if err != nil || n != 3 {
			t.Fatalf("n=%d err=%v", n, err)
		}
		s.waitFor(t, run, "3 indexed", func(c map[int]int) bool { return len(c) == 3 })
	})
}

// The process writing to Splunk is killed with SIGKILL mid-run. Every record it
// reported written must be indexed, and after the engine redelivers the rest
// (from the first record not reported), every record is indexed at least once.
func TestSplunkIntegration_KillMidBatchNoLoss(t *testing.T) {
	s := splunkEnv(t)
	const total, batch = 4000, 200
	run := itRun()
	out := t.TempDir() + "/acked"

	child := func(from int) *exec.Cmd {
		cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^TestSplunkKillHelper$", "-test.count=1") //nolint:gosec // the test binary itself
		cmd.Env = append(os.Environ(), "SPLUNK_KILL_HELPER=1", "SPLUNK_KILL_RUN="+run, "SPLUNK_KILL_OUT="+out,
			fmt.Sprintf("SPLUNK_KILL_FROM=%d", from), fmt.Sprintf("SPLUNK_KILL_TO=%d", total), fmt.Sprintf("SPLUNK_KILL_BATCH=%d", batch))
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		return cmd
	}

	cmd := child(0)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Minute); len(readAcked(t, out)) < 3*batch; {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatal("the writer did not get going")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(time.Duration(rand.IntN(150)) * time.Millisecond) //nolint:gosec // jitter the kill point
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	acked := readAcked(t, out)
	k := len(acked)
	for i, n := range acked {
		if n != i {
			t.Fatalf("acked records are not a prefix: position %d holds %d", i, n)
		}
	}
	if k >= total {
		t.Fatalf("the writer finished before the kill (%d records); raise total", k)
	}
	t.Logf("killed after %d of %d records were reported written", k, total)
	s.waitFor(t, run, "every reported record indexed after the kill", func(c map[int]int) bool {
		for i := 0; i < k; i++ {
			if c[i] == 0 {
				return false
			}
		}
		return true
	})

	cmd = child(k)
	if err := cmd.Run(); err != nil {
		t.Fatalf("redelivery run: %v", err)
	}
	c := s.waitFor(t, run, "every record indexed after redelivery", func(c map[int]int) bool { return len(c) == total })
	dups := 0
	for _, v := range c {
		if v > 1 {
			dups++
		}
	}
	t.Logf("%d records indexed twice (sent before the kill, not reported written, redelivered)", dups)
}

func readAcked(t *testing.T, path string) []int {
	t.Helper()
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []int
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if n, err := strconv.Atoi(sc.Text()); err == nil {
			out = append(out, n)
		} // a torn last line (killed mid-write) is not an ack
	}
	return out
}

// TestSplunkKillHelper is the process TestSplunkIntegration_KillMidBatchNoLoss
// kills. It writes records in batches and appends, fsynced, the n of every
// record a Write reported written: what the SDK would have acked upstream.
func TestSplunkKillHelper(t *testing.T) {
	if os.Getenv("SPLUNK_KILL_HELPER") != "1" {
		t.Skip("helper process only")
	}
	s := &splunkIT{hec: os.Getenv("SPLUNK_HEC_URL")}
	from, _ := strconv.Atoi(os.Getenv("SPLUNK_KILL_FROM"))
	to, _ := strconv.Atoi(os.Getenv("SPLUNK_KILL_TO"))
	batch, _ := strconv.Atoi(os.Getenv("SPLUNK_KILL_BATCH"))
	run := os.Getenv("SPLUNK_KILL_RUN")
	d, err := s.open(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(os.Getenv("SPLUNK_KILL_OUT"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // a temp file named by the parent test
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for start := from; start < to; start += batch {
		end := min(start+batch, to)
		n, err := d.Write(context.Background(), itRecords(run, start, end))
		var b strings.Builder
		for i := start; i < start+n; i++ {
			fmt.Fprintf(&b, "%d\n", i)
		}
		if _, werr := f.WriteString(b.String()); werr != nil {
			t.Fatal(werr)
		}
		if serr := f.Sync(); serr != nil {
			t.Fatal(serr)
		}
		if err != nil {
			t.Fatalf("write %d..%d: %v", start, end, err)
		}
	}
}
