package gcp

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

// fakeGCS is an in-memory bucket with one object whose generation can change.
type fakeGCS struct {
	err        error
	data       []byte
	generation int64
	gets       int
}

func (f *fakeGCS) attrs(_ context.Context, key string) (int64, int64, error) {
	if key != "obj" {
		return 0, 0, storage.ErrObjectNotExist
	}
	return int64(len(f.data)), f.generation, nil
}

func (f *fakeGCS) rangeReader(_ context.Context, _ string, gen, off, length int64) (io.ReadCloser, int64, error) {
	f.gets++
	if f.err != nil {
		return nil, 0, f.err
	}
	if gen != f.generation {
		return nil, 0, storage.ErrObjectNotExist
	}
	end := min(off+length, int64(len(f.data)))
	return io.NopCloser(bytes.NewReader(f.data[off:end])), int64(len(f.data)), nil
}

func (f *fakeGCS) list(_ context.Context, _ string, _ func(objectio.Entry) bool) error { return nil }

func TestOpenGCSWith(t *testing.T) {
	t.Parallel()
	cfg := objectio.Settings{}
	data := strings.Repeat("0123456789", 1000)

	open := func(t *testing.T, f *fakeGCS) *object {
		t.Helper()
		obj, openErr := openObj(t.Context(), f, "obj", cfg)
		require.NoError(t, openErr)
		t.Cleanup(func() { _ = obj.Close() })
		return obj
	}

	t.Run("reads", func(t *testing.T) {
		t.Parallel()
		obj := open(t, &fakeGCS{data: []byte(data), generation: 42})
		assert.Equal(t, "gs://bkt/obj", obj.Info().Name)
		assert.Equal(t, "42", obj.Info().Version)
		got := make([]byte, 20)
		_, readErr := obj.ReadAt(got, 5)
		require.NoError(t, readErr)
		assert.Equal(t, data[5:25], string(got))
	})

	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		_, openErr := openObj(t.Context(), &fakeGCS{generation: 1}, "nope", cfg)
		require.ErrorIs(t, openErr, rangeio.ErrNotFound)
	})

	t.Run("replaced object reports a version change", func(t *testing.T) {
		t.Parallel()
		f := &fakeGCS{data: []byte(data), generation: 1}
		obj := open(t, f)
		f.generation = 2
		_, readErr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, readErr, rangeio.ErrVersionChanged)
	})

	t.Run("permission is not retried", func(t *testing.T) {
		t.Parallel()
		f := &fakeGCS{data: []byte(data), generation: 1}
		obj := open(t, f)
		f.err = &googleapi.Error{Code: http.StatusForbidden}
		_, readErr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, readErr, rangeio.ErrPermission)
		assert.Equal(t, 1, f.gets)
	})
}

func TestNewGCSClient_RefusesPlainHTTPEndpoint(t *testing.T) {
	t.Parallel()
	cfg := objectio.Settings{Endpoint: "http://localhost:4443"}
	_, _, err := newGCSClient(t.Context(), cfg)
	require.ErrorIs(t, err, objectio.ErrInsecure)
}

// object adapts what the provider opens to a ReaderAt, as objectio.Open does.
type object struct {
	*rangeio.ReaderAt

	info rangeio.Info
}

func (o *object) Info() rangeio.Info { return o.info }

func openObj(ctx context.Context, api gcsBucket, key string, _ objectio.Settings) (*object, error) {
	op, err := openGCSWith(ctx, api, "bkt", key)
	if err != nil {
		return nil, err
	}
	ra, err := rangeio.New(ctx, op.Info, op.Reader)
	if err != nil {
		return nil, err
	}
	return &object{ReaderAt: ra, info: op.Info}, nil
}

func TestNewGCSClient_RefusesPlainHTTPEmulatorHostFromTheEnvironment(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "localhost:4443")

	_, _, err := newGCSClient(t.Context(), objectio.Settings{})
	require.ErrorIs(t, err, objectio.ErrInsecure)

	_, closeClient, err := newGCSClient(t.Context(), objectio.Settings{AllowInsecure: true})
	require.NoError(t, err)
	closeClient()
}
