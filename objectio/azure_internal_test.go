//go:build !objectio_no_azure

package objectio

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

// fakeAzure is an in-memory container with one blob whose ETag can change.
type fakeAzure struct {
	err  error
	etag string
	data []byte
	gets int
}

func (f *fakeAzure) attrs(_ context.Context, key string) (int64, string, error) {
	if key != "obj" {
		return 0, "", &azcore.ResponseError{StatusCode: http.StatusNotFound}
	}
	return int64(len(f.data)), f.etag, nil
}

func (f *fakeAzure) rangeReader(_ context.Context, _, etag string, off, length int64) (io.ReadCloser, int64, error) {
	f.gets++
	if f.err != nil {
		return nil, 0, f.err
	}
	if etag != f.etag {
		return nil, 0, &azcore.ResponseError{StatusCode: http.StatusPreconditionFailed}
	}
	end := min(off+length, int64(len(f.data)))
	return io.NopCloser(bytes.NewReader(f.data[off:end])), int64(len(f.data)), nil
}

func (f *fakeAzure) list(context.Context, string, func(Entry) bool) error { return nil }

func TestOpenAzureWith(t *testing.T) {
	t.Parallel()
	cfg, err := newConfig(nil)
	require.NoError(t, err)
	data := strings.Repeat("0123456789", 1000)

	open := func(t *testing.T, f *fakeAzure) *Object {
		t.Helper()
		obj, openErr := openAzureWith(t.Context(), f, "acct/cont", "obj", cfg)
		require.NoError(t, openErr)
		t.Cleanup(func() { _ = obj.Close() })
		return obj
	}

	t.Run("reads", func(t *testing.T) {
		t.Parallel()
		obj := open(t, &fakeAzure{data: []byte(data), etag: `"v1"`})
		assert.Equal(t, "azblob://acct/cont/obj", obj.Info().Name)
		assert.Equal(t, `"v1"`, obj.Info().Version)
		got := make([]byte, 20)
		_, readErr := obj.ReadAt(got, 5)
		require.NoError(t, readErr)
		assert.Equal(t, data[5:25], string(got))
	})

	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		_, openErr := openAzureWith(t.Context(), &fakeAzure{}, "acct/cont", "nope", cfg)
		require.ErrorIs(t, openErr, rangeio.ErrNotFound)
	})

	t.Run("replaced blob reports a version change", func(t *testing.T) {
		t.Parallel()
		f := &fakeAzure{data: []byte(data), etag: `"v1"`}
		obj := open(t, f)
		f.etag = `"v2"`
		_, readErr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, readErr, rangeio.ErrVersionChanged)
	})

	t.Run("permission is not retried", func(t *testing.T) {
		t.Parallel()
		f := &fakeAzure{data: []byte(data), etag: `"v1"`}
		obj := open(t, f)
		f.err = &azcore.ResponseError{StatusCode: http.StatusForbidden}
		_, readErr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, readErr, rangeio.ErrPermission)
		assert.Equal(t, 1, f.gets)
	})
}

func TestAzureErrorsOmitTheRequestURL(t *testing.T) {
	t.Parallel()
	cfg, err := newConfig(nil)
	require.NoError(t, err)
	f := &fakeAzure{data: []byte("0123456789"), etag: `"v1"`}
	obj, err := openAzureWith(t.Context(), f, "acct/cont", "obj", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = obj.Close() })

	f.err = &azcore.ResponseError{
		StatusCode: http.StatusBadGateway,
		ErrorCode:  "ServerBusy",
		RawResponse: &http.Response{
			StatusCode: http.StatusBadGateway,
			Header:     http.Header{},
			Request:    &http.Request{Method: http.MethodGet, URL: &url.URL{Scheme: "https", Host: "h", RawQuery: "sig=SECRET"}},
		},
	}
	_, err = obj.ReadAt(make([]byte, 5), 0)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SECRET")
	assert.Contains(t, err.Error(), "ServerBusy")
}

func TestSplitAzure(t *testing.T) {
	t.Parallel()
	ref, ok := splitAzure("acct/cont/dir/obj")
	assert.True(t, ok)
	assert.Equal(t, azureRef{"acct", "cont", "dir/obj"}, ref)
	_, ok = splitAzure("acct")
	assert.False(t, ok)
}

func TestNewAzureClient_RefusesPlainHTTPEndpoint(t *testing.T) {
	t.Parallel()
	cfg, err := newConfig([]Option{WithEndpoint("http://localhost:4577/acct")})
	require.NoError(t, err)
	_, _, err = newAzureClient("acct", cfg)
	require.ErrorIs(t, err, ErrInsecure)
}
