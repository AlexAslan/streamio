//go:build integration

package azure_test

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
	"github.com/AlexAslan/streamio/rangeio"
)

// The well-known development account and key that Azure emulators accept.
const (
	azAccount = "devstoreaccount1"
	azKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// floci-az runs the Azure Blob emulator: docker run -p 4577:4577 floci/floci-az, then
// FLOCI_AZ_ENDPOINT=http://localhost:4577/devstoreaccount1.
func TestAzureEmulator(t *testing.T) {
	endpoint := os.Getenv("FLOCI_AZ_ENDPOINT")
	if endpoint == "" {
		t.Skip("FLOCI_AZ_ENDPOINT is not set")
	}
	t.Setenv("AZURE_STORAGE_KEY", azKey)
	ctx := t.Context()

	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	cred, err := azblob.NewSharedKeyCredential(azAccount, azKey)
	require.NoError(t, err)
	client, err := azblob.NewClientWithSharedKeyCredential(endpoint, cred, &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{Transport: &http.Client{Transport: tr}, InsecureAllowCredentialWithHTTP: true},
	})
	require.NoError(t, err)

	container := fmt.Sprintf("probe-%d", time.Now().UnixNano()) // the emulator keeps state between runs
	_, err = client.CreateContainer(ctx, container, nil)
	require.NoError(t, err, "create container")

	put := func(key string, body []byte) string {
		resp, perr := client.UploadBuffer(ctx, container, key, body, nil)
		require.NoError(t, perr, "put %s", key)
		return string(*resp.ETag)
	}
	data := make([]byte, 5<<20)
	_, err = rand.Read(data)
	require.NoError(t, err)
	etag := put("data/obj.bin", data)
	t.Logf("etag=%q", etag)

	t.Run("ranged get", func(t *testing.T) {
		resp, derr := client.DownloadStream(ctx, container, "data/obj.bin",
			&azblob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: 100, Count: 100}})
		require.NoError(t, derr)
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		assert.Equal(t, data[100:200], got)
		require.NotNil(t, resp.ContentRange, "no Content-Range")
		t.Logf("content-range=%q", *resp.ContentRange)
	})

	t.Run("if-match mismatch", func(t *testing.T) {
		other := azcore.ETag(`"nope"`)
		_, derr := client.DownloadStream(ctx, container, "data/obj.bin", &azblob.DownloadStreamOptions{
			Range: blob.HTTPRange{Offset: 0, Count: 10},
			AccessConditions: &blob.AccessConditions{
				ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: &other},
			},
		})
		require.Error(t, derr, "emulator ignored If-Match")
		t.Logf("error: %v", derr)
	})

	t.Run("list prefix paginated", func(t *testing.T) {
		for i := range 5 {
			put(fmt.Sprintf("logs/%d.json", i), []byte("x"))
		}
		put("other/z.json", []byte("x"))
		maxResults := int32(2)
		pager := client.NewListBlobsFlatPager(container, &azblob.ListBlobsFlatOptions{
			Prefix: new("logs/"), MaxResults: &maxResults,
		})
		var keys []string
		pages := 0
		for pager.More() {
			page, perr := pager.NextPage(ctx)
			require.NoError(t, perr)
			pages++
			for _, item := range page.Segment.BlobItems {
				keys = append(keys, *item.Name)
			}
		}
		t.Logf("pages=%d keys=%v", pages, keys)
		assert.Len(t, keys, 5)
		assert.Greater(t, pages, 1, "emulator ignored MaxResults")
	})

	opts := []objectio.Option{withProvider, objectio.WithEndpoint(endpoint), objectio.WithAllowInsecure()}
	base := "azblob://" + azAccount + "/" + container + "/"

	t.Run("objectio open and read", func(t *testing.T) {
		obj, oerr := objectio.Open(ctx, base+"data/obj.bin",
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
		entries, lerr := objectio.List(ctx, base+"logs/*.json", opts...)
		require.NoError(t, lerr)
		assert.Len(t, entries, 5)
		assert.Equal(t, base+"logs/0.json", entries[0].URL)
	})

	t.Run("missing and replaced", func(t *testing.T) {
		_, oerr := objectio.Open(ctx, base+"nope", opts...)
		require.ErrorIs(t, oerr, rangeio.ErrNotFound)

		obj, oerr := objectio.Open(ctx, base+"data/obj.bin",
			append(opts, objectio.WithReaderOptions(rangeio.WithBlockSize(1<<20), rangeio.WithMaxRetries(0)))...)
		require.NoError(t, oerr)
		defer obj.Close()
		put("data/obj.bin", data[:len(data)-1])
		_, rerr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, rerr, rangeio.ErrVersionChanged)
	})
}

var withProvider = objectio.WithProviders(azure.New())
