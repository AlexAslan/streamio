package objectio_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

const secret = "X-Amz-Signature=topsecret123"

func openTLS(t *testing.T, s *rangeServer, path, query string, opts ...objectio.Option) (*objectio.Object, error) {
	t.Helper()

	opts = append([]objectio.Option{objectio.WithTLSConfig(s.tlsConfig())}, opts...)
	return objectio.Open(context.Background(), s.url(path, query), opts...)
}

func mustOpen(t *testing.T, s *rangeServer, opts ...objectio.Option) *objectio.Object {
	t.Helper()

	o, err := openTLS(t, s, "/dir/file.bin", "", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	return o
}

func TestOpen_InfoAndReads(t *testing.T) {
	t.Parallel()

	data := testData(100_000)
	s := newServer(t, data, true)
	o := mustOpen(t, s, objectio.WithReaderOptions(rangeio.WithBlockSize(4096)))

	assert.Equal(t, int64(len(data)), o.Info().Size)
	assert.Equal(t, `"v1"`, o.Info().Version)
	assert.Equal(t, s.URL+"/dir/file.bin", o.Info().Name)

	var wg sync.WaitGroup
	var bad atomic.Int64
	for w := range 8 {
		wg.Go(func() {
			for i := range 50 {
				off := int64((w*7919 + i*1237) % (len(data) - 3000))
				buf := make([]byte, 3000)
				if n, err := o.ReadAt(buf, off); err != nil || n != 3000 || !bytes.Equal(buf, data[off:off+3000]) {
					bad.Add(1)
				}
			}
		})
	}
	wg.Wait()
	assert.Zero(t, bad.Load())
	assert.Positive(t, o.Stats().Requests)
}

func TestOpen_SendsIfMatchAndNoCompression(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(10_000), true)
	o := mustOpen(t, s)
	_, err := o.ReadAt(make([]byte, 100), 5000)
	require.NoError(t, err)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.GreaterOrEqual(t, len(s.headers), 2)
	assert.Empty(t, s.headers[0].Get("If-Match"), "the probe has no version to pin yet")
	last := s.headers[len(s.headers)-1]
	assert.Equal(t, `"v1"`, last.Get("If-Match"))
	assert.Empty(t, last.Get("Accept-Encoding"), "content decoding would break byte ranges")
	assert.Equal(t, "streamio-objectio", last.Get("User-Agent"))
}

func TestOpen_WeakETagIsNotPinned(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(1000), true)
	s.set(func(s *rangeServer) { s.etag = `W/"weak"` })
	o := mustOpen(t, s)

	assert.Empty(t, o.Info().Version)
	_, err := o.ReadAt(make([]byte, 10), 0)
	require.NoError(t, err)

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.headers {
		assert.Empty(t, h.Get("If-Match"))
	}
}

func TestOpen_EmptyObject(t *testing.T) {
	t.Parallel()

	s := newServer(t, nil, true)
	o := mustOpen(t, s)

	assert.Zero(t, o.Info().Size)
	n, err := o.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, io.EOF)
	assert.Zero(t, n)
}

func TestOpen_RejectsWhatItCannotRead(t *testing.T) {
	t.Parallel()

	plain := newServer(t, testData(100), false)
	ranged := newServer(t, testData(100), true)
	ranged.set(func(s *rangeServer) { s.ignoreRange = true })

	tests := []struct {
		want error
		name string
		url  string
		opts []objectio.Option
	}{
		{name: "http without opt-in", url: plain.url("/f", ""), want: objectio.ErrInsecure},
		{name: "unknown scheme", url: "ftp://host/file", want: objectio.ErrUnsupportedScheme},
		{name: "cloud scheme not built yet", url: "azblob://account/container/key", want: objectio.ErrUnsupportedScheme},
		{
			name: "server ignores ranges", url: ranged.url("/f", ""), want: rangeio.ErrRangeUnsupported,
			opts: []objectio.Option{objectio.WithTLSConfig(ranged.tlsConfig())},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := objectio.Open(context.Background(), tt.url, tt.opts...)
			require.ErrorIs(t, err, tt.want)
		})
	}
}

func TestOpen_PlainHTTPWithOptIn(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(5000), false)
	o, err := objectio.Open(context.Background(), s.url("/f.bin", ""), objectio.WithAllowInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Close() })

	buf := make([]byte, 100)
	_, err = o.ReadAt(buf, 1000)
	require.NoError(t, err)
	assert.Equal(t, s.data[1000:1100], buf)
}

func TestOpen_InvalidURLIsNotEchoed(t *testing.T) {
	t.Parallel()

	_, err := objectio.Open(context.Background(), "https://bad host/path?"+secret)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "topsecret")
}

func TestOpen_StatusErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   error
		name   string
		status int
	}{
		{name: "not found", status: http.StatusNotFound, want: rangeio.ErrNotFound},
		{name: "forbidden", status: http.StatusForbidden, want: rangeio.ErrPermission},
		{name: "unauthorized", status: http.StatusUnauthorized, want: rangeio.ErrPermission},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newServer(t, testData(100), true)
			s.set(func(s *rangeServer) { s.status = tt.status })

			_, err := openTLS(t, s, "/f", secret)
			require.ErrorIs(t, err, tt.want)
			assert.NotContains(t, err.Error(), "topsecret", "a presigned signature must never reach an error")
		})
	}
}

func TestOpen_NoSecretInAnyErrorPath(t *testing.T) {
	t.Parallel()

	t.Run("connection refused", func(t *testing.T) {
		t.Parallel()

		s := newServer(t, testData(10), true)
		target := s.url("/f", secret)
		s.Close()

		_, err := objectio.Open(context.Background(), target, objectio.WithTLSConfig(s.tlsConfig()))
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "topsecret")
		assert.NotContains(t, err.Error(), "?")
	})

	t.Run("redirect loop", func(t *testing.T) {
		t.Parallel()

		s := newServer(t, testData(10), true)
		s.set(func(s *rangeServer) { s.redirect = "/elsewhere" })
		// Every path other than /elsewhere redirects to it; /elsewhere then redirects to itself via the
		// handler's own path check, so give it a loop instead.
		s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, r.URL.Path+"x?"+r.URL.RawQuery, http.StatusFound)
		})

		_, err := openTLS(t, s, "/f", secret)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "topsecret")
		assert.Contains(t, err.Error(), "redirect")
	})

	t.Run("cancelled context", func(t *testing.T) {
		t.Parallel()

		s := newServer(t, testData(10), true)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := objectio.Open(ctx, s.url("/f", secret), objectio.WithTLSConfig(s.tlsConfig()))
		require.ErrorIs(t, err, context.Canceled)
		assert.NotContains(t, err.Error(), "topsecret")
	})

	t.Run("a failure during a read", func(t *testing.T) {
		t.Parallel()

		s := newServer(t, testData(5000), true)
		o, err := openTLS(t, s, "/f", secret, objectio.WithReaderOptions(rangeio.WithMaxRetries(0)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = o.Close() })
		assert.NotContains(t, o.Info().Name, "topsecret")

		s.set(func(s *rangeServer) { s.status = http.StatusInternalServerError })
		_, err = o.ReadAt(make([]byte, 10), 0)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "topsecret")
	})
}

func TestOpen_RefusesRedirectToPlainHTTP(t *testing.T) {
	t.Parallel()

	plain := newServer(t, testData(10), false)
	secure := newServer(t, testData(10), true)
	secure.Config.Handler = http.RedirectHandler(plain.url("/f", ""), http.StatusFound)

	_, err := openTLS(t, secure, "/f", "")
	require.ErrorIs(t, err, objectio.ErrInsecure)
}

func TestOpen_FollowsAFewRedirects(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(2000), true)
	s.set(func(s *rangeServer) { s.redirect = "/real" })

	o, err := openTLS(t, s, "/start", "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Close() })
	assert.Equal(t, int64(2000), o.Info().Size)
}

func TestReader_ObjectReplacedWhileReading(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(20_000), true)
	o := mustOpen(t, s, objectio.WithReaderOptions(rangeio.WithBlockSize(4096), rangeio.WithReadAhead(0)))

	_, err := o.ReadAt(make([]byte, 100), 0)
	require.NoError(t, err)

	s.set(func(s *rangeServer) { s.etag = `"v2"` })
	before := s.requests.Load()
	_, err = o.ReadAt(make([]byte, 100), 8192)
	require.ErrorIs(t, err, rangeio.ErrVersionChanged)
	assert.Equal(t, before+1, s.requests.Load(), "a replaced object is not retried")
}

func TestReader_RetriesTransientServerErrors(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(5000), true)
	o := mustOpen(t, s)

	s.failNext.Store(2)
	buf := make([]byte, 100)
	_, err := o.ReadAt(buf, 100)
	require.NoError(t, err)
	assert.Equal(t, s.data[100:200], buf)
	assert.Equal(t, int64(2), o.Stats().Retries)
}

func TestReader_ContentEncodedResponseIsRefused(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(5000), true)
	o := mustOpen(t, s, objectio.WithReaderOptions(rangeio.WithMaxRetries(0)))

	inner := s.Config.Handler
	s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		inner.ServeHTTP(w, r)
	})
	_, err := o.ReadAt(make([]byte, 10), 100)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "content-encoded")
}

func TestSource_StreamsNDJSON(t *testing.T) {
	t.Parallel()

	var b bytes.Buffer
	for i := range 4000 {
		b.WriteString(`{"id":`)
		b.WriteRune(rune('0' + i%10))
		b.WriteString(`,"msg":"hello world","flag":true}` + "\n")
	}
	s := newServer(t, b.Bytes(), true)
	o, err := openTLS(t, s, "/logs/data.ndjson", "", objectio.WithReaderOptions(rangeio.WithBlockSize(8192)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Close() })

	var rows atomic.Int64
	res, err := streamio.ProcessReaderAt(context.Background(), o.Source(),
		func(context.Context, []byte) error { rows.Add(1); return nil })
	require.NoError(t, err)
	assert.Equal(t, int64(4000), res.Stats.RowsRead)
	assert.Equal(t, int64(4000), rows.Load())
}

func TestOpen_InvalidOptions(t *testing.T) {
	t.Parallel()

	_, err := objectio.Open(context.Background(), "https://host/f", objectio.WithWorkers(0))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be positive")
}
