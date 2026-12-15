package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// objectServer serves body at /logs.ndjson with range support, as an object store would.
func objectServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/logs.ndjson" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		http.ServeContent(w, r, "logs.ndjson", time.Unix(0, 0), strings.NewReader(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func ndjsonBody(rows int) string {
	var b strings.Builder
	for range rows {
		b.WriteString(`{"level":"info","msg":"hello"}` + "\n")
	}
	return b.String()
}

func TestIsObjectURL(t *testing.T) {
	for in, want := range map[string]bool{
		"s3://b/k": true, "gs://b/k": true, "azblob://a/c/k": true, "https://h/k": true, "HTTPS://h/k": true,
		"/data/a.ndjson": false, "a.parquet": false, `C:\data\a.csv`: false, "ftp://h/k": false,
	} {
		if got := isObjectURL(in); got != want {
			t.Errorf("isObjectURL(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestDisplayName_HidesSignatures(t *testing.T) {
	got := displayName("https://user:pw@host/path/a.parquet?X-Amz-Signature=topsecret")
	if strings.Contains(got, "topsecret") || strings.Contains(got, "pw") {
		t.Errorf("displayName leaks a secret: %q", got)
	}
	if local := displayName("/local/a.parquet?x=1"); local != "/local/a.parquet?x=1" {
		t.Errorf("a local path changed: %q", local)
	}
}

func TestRunConvert_FromAnObject(t *testing.T) {
	const rows = 40
	srv := objectServer(t, ndjsonBody(rows))
	out := filepath.Join(t.TempDir(), "out.json")

	err := runConvert(context.Background(), convertFlags{
		in: srv.URL + "/logs.ndjson", out: out, remote: remoteFlags{allowInsecure: true},
	}, "json")
	if err != nil {
		t.Fatalf("runConvert: %v", err)
	}
	if got := countNDJSONLines(t, out); got != rows {
		t.Errorf("output has %d lines, want %d", got, rows)
	}
}

func TestRunStats_FromAnObject(t *testing.T) {
	srv := objectServer(t, ndjsonBody(30))
	var out bytes.Buffer

	err := runStats(context.Background(), &out, statsFlags{
		in: srv.URL + "/logs.ndjson", output: "table", top: 5, maxValueWidth: 40, remote: remoteFlags{allowInsecure: true},
	})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}
	if got := out.String(); !strings.Contains(got, "level") || !strings.Contains(got, "hello") {
		t.Errorf("table does not describe the object:\n%s", got)
	}
}

func TestRunConvert_ObjectErrorsDoNotLeakTheQuery(t *testing.T) {
	srv := objectServer(t, "x")
	in := srv.URL + "/missing.ndjson?sig=topsecret"

	err := runConvert(context.Background(), convertFlags{
		in: in, out: filepath.Join(t.TempDir(), "out.json"), remote: remoteFlags{allowInsecure: true},
	}, "json")
	if err == nil {
		t.Fatal("expected an error for a missing object")
	}
	if strings.Contains(err.Error(), "topsecret") {
		t.Errorf("error leaks the signature: %v", err)
	}
}

func TestRunConvert_RefusesPlainHTTPUnlessAllowed(t *testing.T) {
	srv := objectServer(t, ndjsonBody(1))
	out := filepath.Join(t.TempDir(), "out.json")

	err := runConvert(context.Background(), convertFlags{in: srv.URL + "/logs.ndjson", out: out}, "json")
	if err == nil {
		t.Fatal("expected a plain http:// object to be refused")
	}
	if _, statErr := os.Stat(out); statErr == nil {
		if data, _ := os.ReadFile(out); len(data) > 0 {
			t.Errorf("output was written despite the refusal")
		}
	}
}

// TestRunConvert_OpensAnObjectOnce checks the open probe, a one-byte range, is sent once even though the
// format is detected before the read.
func TestRunConvert_OpensAnObjectOnce(t *testing.T) {
	var probes atomic.Int32
	inner := objectServer(t, ndjsonBody(10))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			probes.Add(1)
		}
		inner.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	err := runConvert(context.Background(), convertFlags{
		in: srv.URL + "/logs.ndjson", out: filepath.Join(t.TempDir(), "out.json"), remote: remoteFlags{allowInsecure: true},
	}, "json")
	if err != nil {
		t.Fatalf("runConvert: %v", err)
	}
	if got := probes.Load(); got != 1 {
		t.Errorf("the object was opened %d times, want 1", got)
	}
}

func TestRemoteFlags_AnonymousIsPassedOn(t *testing.T) {
	t.Parallel()
	with := (&remoteFlags{anonymous: true}).options()
	without := (&remoteFlags{}).options()
	if len(with) != len(without)+1 {
		t.Fatalf("--anonymous should add one option: got %d, want %d", len(with), len(without)+1)
	}
}
