package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexAslan/streamio/objectio"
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
	if !errors.Is(err, objectio.ErrInsecure) {
		t.Fatalf("got %v, want objectio.ErrInsecure for a plain http:// object", err)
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

// authorizationSeen opens s3://bucket/key.json against a server that refuses every request, and returns the
// Authorization header of each request it got.
func authorizationSeen(t *testing.T, f remoteFlags) []string {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	var (
		mu   sync.Mutex
		seen []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Get("Authorization"))
		mu.Unlock()
		http.Error(w, "refused", http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	f.endpoint, f.pathStyle, f.allowInsecure = srv.URL, true, true
	if _, err := openObject(context.Background(), "s3://bucket/key.json", &f); err == nil {
		t.Fatal("expected the server's refusal to be an error")
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]string(nil), seen...)
}

func TestAnonymousFlag_SendsNoCredentials(t *testing.T) {
	signed := authorizationSeen(t, remoteFlags{})
	if len(signed) == 0 || signed[0] == "" {
		t.Fatalf("without --anonymous the request should be signed, got %q", signed)
	}
	for _, got := range authorizationSeen(t, remoteFlags{anonymous: true}) {
		if got != "" {
			t.Errorf("--anonymous still sent credentials: %q", got)
		}
	}
}

func TestObjectFlagsAreRefusedForALocalPath(t *testing.T) {
	t.Parallel()
	local := filepath.Join(t.TempDir(), "in.ndjson")
	if err := os.WriteFile(local, []byte(ndjsonBody(1)), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]remoteFlags{
		"endpoint": {endpoint: "http://x"}, "region": {region: "eu-west-1"}, "path-style": {pathStyle: true},
		"allow-insecure": {allowInsecure: true}, "anonymous": {anonymous: true},
		"header-env": {headerEnv: []string{"X-Api-Key=KEY"}},
	} {
		_, err := f.openInput(context.Background(), local)
		if !errors.Is(err, errObjectFlagsOnLocalPath) || !strings.Contains(err.Error(), "--"+name) {
			t.Errorf("%s: got %v, want errObjectFlagsOnLocalPath naming the flag", name, err)
		}
	}
	if _, err := (&remoteFlags{}).openInput(context.Background(), local); err != nil {
		t.Errorf("a local path with no object flags: %v", err)
	}
}

// keyedServer serves body only to requests that carry X-Api-Key: want.
func keyedServer(t *testing.T, body, want string) *httptest.Server {
	t.Helper()
	inner := objectServer(t, body)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != want {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		inner.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRunConvert_HeaderFromTheEnvironment(t *testing.T) {
	const key = "k3y-value"
	t.Setenv("STREAMIO_TEST_KEY", key)
	srv := keyedServer(t, ndjsonBody(12), key)
	trust := &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}
	trust.RootCAs.AddCert(srv.Certificate())
	out := filepath.Join(t.TempDir(), "out.json")

	err := runConvert(context.Background(), convertFlags{
		in: srv.URL + "/logs.ndjson", out: out,
		remote: remoteFlags{tls: trust, headerEnv: []string{"X-Api-Key=STREAMIO_TEST_KEY"}},
	}, "json")
	if err != nil {
		t.Fatalf("runConvert: %v", err)
	}
	if got := countNDJSONLines(t, out); got != 12 {
		t.Errorf("output has %d lines, want 12", got)
	}

	err = runConvert(context.Background(), convertFlags{
		in: srv.URL + "/logs.ndjson", out: out, remote: remoteFlags{tls: trust},
	}, "json")
	if err == nil {
		t.Error("expected the server to refuse a request with no key")
	}
}

func TestRunConvert_HeaderEnvProblems(t *testing.T) {
	t.Setenv("STREAMIO_TEST_KEY", "k3y-value")
	t.Setenv("STREAMIO_TEST_EMPTY", "")
	for name, pair := range map[string]string{
		"no equals sign":      "Bearer-abc123",
		"unset variable":      "X-Api-Key=STREAMIO_TEST_UNSET_VAR",
		"reserved header":     "Range=STREAMIO_TEST_KEY",
		"empty variable name": "X-Api-Key=",
		"empty variable":      "X-Api-Key=STREAMIO_TEST_EMPTY",
		"named twice":         "x-api-key=STREAMIO_TEST_KEY",
	} {
		t.Run(name, func(t *testing.T) {
			err := runConvert(context.Background(), convertFlags{
				in: "https://host/f.ndjson", out: filepath.Join(t.TempDir(), "o.json"),
				remote: remoteFlags{headerEnv: []string{pair}},
			}, "json")
			if name == "named twice" {
				err = runConvert(context.Background(), convertFlags{
					in: "https://host/f.ndjson", out: filepath.Join(t.TempDir(), "o.json"),
					remote: remoteFlags{headerEnv: []string{"X-Api-Key=STREAMIO_TEST_KEY", pair}},
				}, "json")
			}
			// Refused before any request: the host does not exist, so a network error would be a different one.
			if !errors.Is(err, errBadHeaderFlag) && !errors.Is(err, objectio.ErrBadHeader) {
				t.Fatalf("got %v, want a header error", err)
			}
			if strings.Contains(err.Error(), "k3y-value") || strings.Contains(err.Error(), "abc123") {
				t.Errorf("error shows the header value: %v", err)
			}
		})
	}
}
