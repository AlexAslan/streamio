package objectio_test

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

// memProvider serves one in-memory object for the scheme "mem", and counts how often it is closed.
type memProvider struct {
	scheme string
	listed string
	data   []byte
	closes int
}

func (m *memProvider) Scheme() string { return m.scheme }

func (m *memProvider) Open(_ context.Context, u *url.URL, _ objectio.Settings) (objectio.Opened, error) {
	return objectio.Opened{
		Reader: m,
		Close:  func() { m.closes++ },
		Info:   rangeio.Info{Name: m.scheme + "://" + u.Host + u.Path, Version: "v1", Size: int64(len(m.data))},
	}, nil
}

func (m *memProvider) List(_ context.Context, rest string, _ objectio.Settings) ([]objectio.Entry, error) {
	m.listed = rest
	return []objectio.Entry{{Name: "a"}}, nil
}

func (m *memProvider) ReadRange(_ context.Context, off, length int64) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(m.data[off : off+length])), nil
}

func TestProviders_OpenAndListDispatchByScheme(t *testing.T) {
	t.Parallel()

	m := &memProvider{data: []byte("hello, provider"), scheme: "mem"}
	obj, err := objectio.Open(t.Context(), "MEM://bucket/key", objectio.WithProviders(m))
	require.NoError(t, err)

	got := make([]byte, 5)
	_, err = obj.ReadAt(got, 7)
	require.NoError(t, err)
	assert.Equal(t, "provi", string(got))
	assert.Equal(t, "mem://bucket/key", obj.Info().Name)

	require.NoError(t, obj.Close())
	assert.Equal(t, 1, m.closes, "closing the object releases the provider's connections")

	entries, err := objectio.List(t.Context(), "mem://bucket/logs/*", objectio.WithProviders(m))
	require.NoError(t, err)
	assert.Equal(t, "bucket/logs/*", m.listed)
	assert.Len(t, entries, 1)
}

func TestProviders_SchemeWithoutOneIsUnsupported(t *testing.T) {
	t.Parallel()

	for _, scheme := range []string{"s3", "gs", "azblob"} {
		_, err := objectio.Open(t.Context(), scheme+"://bucket/key")
		require.ErrorIs(t, err, objectio.ErrUnsupportedScheme, scheme)
		_, err = objectio.List(t.Context(), scheme+"://bucket/*")
		require.ErrorIs(t, err, objectio.ErrUnsupportedScheme, scheme)
	}
}

func TestProviders_ClosesWhenTheReaderCannotBeBuilt(t *testing.T) {
	t.Parallel()

	m := &memProvider{scheme: "mem"}
	_, err := objectio.Open(t.Context(), "mem://bucket/key", objectio.WithProviders(m),
		objectio.WithReaderOptions(rangeio.WithBlockSize(-1)))
	require.Error(t, err)
	assert.Equal(t, 1, m.closes)
}

func TestProviders_InvalidProvidersAreRefused(t *testing.T) {
	t.Parallel()

	for name, p := range map[string]objectio.Provider{
		"nil":       nil,
		"no scheme": &memProvider{},
		"https":     &memProvider{scheme: "https"},
		"http":      &memProvider{scheme: "HTTP"},
	} {
		_, err := objectio.Open(t.Context(), "mem://bucket/key", objectio.WithProviders(p))
		require.Error(t, err, name)
	}
}

func TestProviders_TwoForOneSchemeAreRefused(t *testing.T) {
	t.Parallel()

	_, err := objectio.Open(t.Context(), "mem://bucket/key",
		objectio.WithProviders(&memProvider{scheme: "mem"}, &memProvider{scheme: "MEM"}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "two providers")
}
