package objectio_test

import (
	"bytes"
	"crypto/tls"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// rangeServer is an object store stand-in: ServeContent handles Range and If-Match, and the fields let a
// test replace the object, refuse ranges or fail requests.
type rangeServer struct {
	*httptest.Server
	etag        string
	redirect    string
	headers     []http.Header
	data        []byte
	requests    atomic.Int64
	failNext    atomic.Int64
	status      int
	mu          sync.Mutex
	ignoreRange bool
}

func newServer(t *testing.T, data []byte, tlsOn bool) *rangeServer {
	t.Helper()

	s := &rangeServer{data: data, etag: `"v1"`}
	handler := http.HandlerFunc(s.serve)
	quiet := log.New(io.Discard, "", 0)
	if tlsOn {
		s.Server = httptest.NewUnstartedServer(handler)
		s.Config.ErrorLog = quiet
		s.StartTLS()
	} else {
		s.Server = httptest.NewServer(handler)
	}
	t.Cleanup(s.Close)
	return s
}

func (s *rangeServer) serve(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)

	s.mu.Lock()
	s.headers = append(s.headers, r.Header.Clone())
	data, etag, status, redirect, ignore := s.data, s.etag, s.status, s.redirect, s.ignoreRange
	s.mu.Unlock()

	if s.failNext.Add(-1) >= 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if redirect != "" && r.URL.Path != redirect {
		http.Redirect(w, r, redirect, http.StatusFound)
		return
	}
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	if ignore {
		r.Header.Del("Range")
	}
	http.ServeContent(w, r, "object.bin", time.Time{}, bytes.NewReader(data))
}

func (s *rangeServer) set(f func(*rangeServer)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

// url returns the object's URL; query, if set, stands in for a presigned signature.
func (s *rangeServer) url(path, query string) string {
	u := s.URL + path
	if query != "" {
		u += "?" + query
	}
	return u
}

// tlsConfig trusts the test server's certificate.
func (s *rangeServer) tlsConfig() *tls.Config {
	return s.Client().Transport.(*http.Transport).TLSClientConfig
}

func testData(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*31 + i/251 + 7)
	}
	return data
}
