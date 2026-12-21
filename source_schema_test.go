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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/matryer/is"
)

// updateScript returns, for every response, one update record whose Before and
// After images have the shapes given as JS object literals.
func updateScript(before, after string) string {
	return fmt.Sprintf(`
function parseResponse(bytes) {
    var rec = new Record()
    rec.Position = "p1"
    rec.Operation = "update"
    rec.Key = new RawData("k1")
    rec.Payload.Before = new StructuredData()
    rec.Payload.After = new StructuredData()
    Object.assign(rec.Payload.Before, %s)
    Object.assign(rec.Payload.After, %s)
    var resp = new Response()
    resp.Records = [rec]
    return resp
}
`, before, after)
}

// readThroughSDK runs the connector as the engine does: the full SDK source
// middleware chain (schema extraction and encoding are on by default), an
// HTTP server, a JS response script and a real Read. It returns the record the
// engine would receive and its payload schema.
func readThroughSDK(t *testing.T, before, after string) (opencdc.Record, schema.Schema, error) {
	t.Helper()
	is := is.New(t)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	script := filepath.Join(t.TempDir(), "parse_response.js")
	is.NoErr(os.WriteFile(script, []byte(updateScript(before, after)), 0o600))

	src := NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx,
		map[string]string{
			"url":                  srv.URL,
			"method":               "GET",
			"script.parseResponse": script,
		},
		src.Config(),
		Connector.NewSpecification().SourceParams,
	))
	is.NoErr(src.Open(ctx, nil))
	t.Cleanup(func() { _ = src.Teardown(ctx) })

	rec, err := src.Read(ctx)
	if err != nil {
		return opencdc.Record{}, schema.Schema{}, err
	}

	subject, err := rec.Metadata.GetPayloadSchemaSubject()
	is.NoErr(err)
	version, err := rec.Metadata.GetPayloadSchemaVersion()
	is.NoErr(err)
	sch, err := schema.Get(ctx, subject, version)
	is.NoErr(err)
	return rec, sch, nil
}

func decodeImage(t *testing.T, sch schema.Schema, d opencdc.Data) opencdc.StructuredData {
	t.Helper()
	var out opencdc.StructuredData
	if err := sch.Unmarshal(d.Bytes(), &out); err != nil {
		t.Fatalf("decoding with the carried schema: %v", err)
	}
	return out
}

// Invariant 6: schema handling never silently mangles data. The SDK used to
// infer the payload schema from After alone, so a field that only Before had
// was dropped, and a field only After had made every read fail.
func TestSource_UpdateImagesOfDifferentShape(t *testing.T) {
	tests := []struct {
		name          string
		before, after string
		wantBefore    opencdc.StructuredData
		wantAfter     opencdc.StructuredData
	}{
		{
			name:       "field removed: only in before",
			before:     `{id: 1, legacy: "old value"}`,
			after:      `{id: 1}`,
			wantBefore: opencdc.StructuredData{"id": int64(1), "legacy": "old value"},
			wantAfter:  opencdc.StructuredData{"id": int64(1), "legacy": nil},
		},
		{
			name:       "field added: only in after",
			before:     `{id: 1}`,
			after:      `{id: 1, added: "new value"}`,
			wantBefore: opencdc.StructuredData{"id": int64(1), "added": nil},
			wantAfter:  opencdc.StructuredData{"id": int64(1), "added": "new value"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			rec, sch, err := readThroughSDK(t, tc.before, tc.after)
			is.NoErr(err)
			is.Equal(rec.Operation, opencdc.OperationUpdate)

			// An image that did not carry an optional field decodes it as null.
			is.Equal(decodeImage(t, sch, rec.Payload.Before), tc.wantBefore)
			is.Equal(decodeImage(t, sch, rec.Payload.After), tc.wantAfter)
		})
	}
}
