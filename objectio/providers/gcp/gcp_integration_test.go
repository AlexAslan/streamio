//go:build integration

package gcp_test

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/gcp"
	"github.com/AlexAslan/streamio/rangeio"
)

// floci-gcp runs the GCS emulator: docker run -p 4588:4588 floci/floci-gcp, then
// FLOCI_GCS_ENDPOINT=http://localhost:4588/storage/v1/.
func TestGCSEmulator(t *testing.T) {
	endpoint := os.Getenv("FLOCI_GCS_ENDPOINT")
	if endpoint == "" {
		t.Skip("FLOCI_GCS_ENDPOINT is not set")
	}
	ctx := t.Context()
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	client, err := storage.NewClient(ctx, option.WithEndpoint(endpoint), option.WithoutAuthentication(),
		option.WithHTTPClient(&http.Client{Transport: tr}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	bucket := fmt.Sprintf("probe-%d", time.Now().UnixNano()) // the emulator keeps state between runs
	bkt := client.Bucket(bucket)
	require.NoError(t, bkt.Create(ctx, "test-project", nil), "create bucket")

	put := func(key string, body []byte) int64 {
		w := bkt.Object(key).NewWriter(ctx)
		_, werr := w.Write(body)
		require.NoError(t, werr)
		require.NoError(t, w.Close(), "put %s", key)
		return w.Attrs().Generation
	}
	data := make([]byte, 5<<20)
	_, err = rand.Read(data)
	require.NoError(t, err)
	gen := put("data/obj.bin", data)
	t.Logf("generation=%d", gen)

	t.Run("ranged read of a generation", func(t *testing.T) {
		r, rerr := bkt.Object("data/obj.bin").Generation(gen).NewRangeReader(ctx, 100, 100)
		require.NoError(t, rerr)
		defer r.Close()
		got, _ := io.ReadAll(r)
		assert.Equal(t, data[100:200], got)
		t.Logf("attrs size=%d start=%d", r.Attrs.Size, r.Attrs.StartOffset)
	})

	t.Run("unknown generation", func(t *testing.T) {
		_, rerr := bkt.Object("data/obj.bin").Generation(gen+999).NewRangeReader(ctx, 0, 10)
		require.Error(t, rerr, "emulator ignored the generation")
		t.Logf("error: %v", rerr)
	})

	t.Run("list prefix paginated", func(t *testing.T) {
		for i := range 5 {
			put(fmt.Sprintf("logs/%d.json", i), []byte("x"))
		}
		put("other/z.json", []byte("x"))
		it := bkt.Objects(ctx, &storage.Query{Prefix: "logs/"})
		it.PageInfo().MaxSize = 2
		var keys []string
		for {
			a, nerr := it.Next()
			if errors.Is(nerr, iterator.Done) {
				break
			}
			require.NoError(t, nerr)
			keys = append(keys, a.Name)
		}
		assert.Len(t, keys, 5)
	})

	opts := []objectio.Option{withProvider, objectio.WithEndpoint(endpoint), objectio.WithAllowInsecure()}

	t.Run("objectio open and read", func(t *testing.T) {
		obj, oerr := objectio.Open(ctx, "gs://"+bucket+"/data/obj.bin",
			append(opts, objectio.WithReaderOptions(rangeio.WithBlockSize(1<<20)))...)
		require.NoError(t, oerr)
		defer obj.Close()
		assert.Equal(t, int64(len(data)), obj.Info().Size)
		got := make([]byte, len(data))
		n, rerr := obj.ReadAt(got, 0)
		require.NoError(t, rerr)
		assert.Equal(t, len(data), n)
		assert.True(t, bytes.Equal(data, got))
		t.Logf("stats=%+v", obj.Stats())
	})

	t.Run("objectio list", func(t *testing.T) {
		entries, lerr := objectio.List(ctx, "gs://"+bucket+"/logs/*.json", opts...)
		require.NoError(t, lerr)
		assert.Len(t, entries, 5)
		assert.Equal(t, "gs://"+bucket+"/logs/0.json", entries[0].URL)
	})

	t.Run("missing and replaced", func(t *testing.T) {
		_, oerr := objectio.Open(ctx, "gs://"+bucket+"/nope", opts...)
		require.ErrorIs(t, oerr, rangeio.ErrNotFound)

		obj, oerr := objectio.Open(ctx, "gs://"+bucket+"/data/obj.bin",
			append(opts, objectio.WithReaderOptions(rangeio.WithBlockSize(1<<20), rangeio.WithMaxRetries(0)))...)
		require.NoError(t, oerr)
		defer obj.Close()
		put("data/obj.bin", data[:len(data)-1])
		_, rerr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, rerr, rangeio.ErrVersionChanged)
	})
}

var withProvider = objectio.WithProviders(gcp.New())
