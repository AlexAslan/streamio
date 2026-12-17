//go:build integration

package aws_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	awsprovider "github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/rangeio"
)

// floci runs the AWS emulator: docker run -p 4566:4566 floci/floci, then FLOCI_S3_ENDPOINT=http://localhost:4566.
func s3Endpoint(t *testing.T) string {
	t.Helper()
	endpoint := os.Getenv("FLOCI_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("FLOCI_S3_ENDPOINT is not set")
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	return endpoint
}

func newSDKClient(ctx context.Context, t *testing.T, endpoint string) *s3.Client {
	t.Helper()
	tr := &http.Transport{}
	httpClient := &http.Client{Transport: tr}
	t.Cleanup(tr.CloseIdleConnections)
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithHTTPClient(httpClient))
	require.NoError(t, err)
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func TestS3Emulator(t *testing.T) {
	endpoint := s3Endpoint(t)
	ctx := t.Context()
	client := newSDKClient(ctx, t, endpoint)
	bucket := fmt.Sprintf("probe-%d", time.Now().UnixNano()) // the emulator keeps state between runs

	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err, "create bucket")

	data := make([]byte, 5<<20)
	_, err = rand.Read(data)
	require.NoError(t, err)
	put := func(key string, body []byte) string {
		out, perr := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		})
		require.NoError(t, perr, "put %s", key)
		return aws.ToString(out.ETag)
	}
	etag := put("data/obj.bin", data)
	t.Logf("etag=%q", etag)

	t.Run("ranged get", func(t *testing.T) {
		out, gerr := client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("data/obj.bin"), Range: aws.String("bytes=100-199"),
		})
		require.NoError(t, gerr)
		defer out.Body.Close()
		got, _ := io.ReadAll(out.Body)
		assert.Equal(t, data[100:200], got)
		t.Logf("content-range=%q", aws.ToString(out.ContentRange))
		assert.NotEmpty(t, aws.ToString(out.ContentRange))
	})

	t.Run("if-match mismatch", func(t *testing.T) {
		_, gerr := client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("data/obj.bin"),
			Range: aws.String("bytes=0-9"), IfMatch: aws.String(`"nope"`),
		})
		require.Error(t, gerr, "emulator ignored If-Match")
		t.Logf("error: %v", gerr)
	})

	t.Run("list prefix paginated", func(t *testing.T) {
		for i := range 5 {
			put(fmt.Sprintf("logs/%d.json", i), []byte("x"))
		}
		put("logs/", nil)
		put("other/z.json", []byte("x"))
		var keys []string
		pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: aws.String(bucket), Prefix: aws.String("logs/"), MaxKeys: aws.Int32(2),
		})
		npages := 0
		for pages.HasMorePages() {
			page, perr := pages.NextPage(ctx)
			require.NoError(t, perr)
			npages++
			for _, o := range page.Contents {
				keys = append(keys, aws.ToString(o.Key))
			}
		}
		t.Logf("pages=%d keys=%v", npages, keys)
		assert.Len(t, keys, 6, "5 objects plus the marker")
		assert.Greater(t, npages, 1, "emulator ignored MaxKeys")
	})

	t.Run("objectio open and read", func(t *testing.T) {
		opts := []objectio.Option{
			withProvider, objectio.WithEndpoint(endpoint), objectio.WithPathStyle(), objectio.WithAllowInsecure(),
			objectio.WithReaderOptions(rangeio.WithBlockSize(1 << 20)),
		}
		obj, oerr := objectio.Open(ctx, "s3://"+bucket+"/data/obj.bin", opts...)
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
		entries, lerr := objectio.List(ctx, "s3://"+bucket+"/logs/*.json",
			withProvider, objectio.WithEndpoint(endpoint), objectio.WithPathStyle(), objectio.WithAllowInsecure())
		require.NoError(t, lerr)
		assert.Len(t, entries, 5)
		assert.Equal(t, "s3://"+bucket+"/logs/0.json", entries[0].URL)
	})

	t.Run("missing and replaced", func(t *testing.T) {
		opts := []objectio.Option{withProvider, objectio.WithEndpoint(endpoint), objectio.WithPathStyle(), objectio.WithAllowInsecure()}
		_, oerr := objectio.Open(ctx, "s3://"+bucket+"/nope", opts...)
		require.ErrorIs(t, oerr, rangeio.ErrNotFound)

		obj, oerr := objectio.Open(ctx, "s3://"+bucket+"/data/obj.bin",
			append(opts, objectio.WithReaderOptions(rangeio.WithBlockSize(1<<20), rangeio.WithMaxRetries(0)))...)
		require.NoError(t, oerr)
		defer obj.Close()
		put("data/obj.bin", data[:len(data)-1])
		_, rerr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, rerr, rangeio.ErrVersionChanged)
	})
}

var withProvider = objectio.WithProviders(awsprovider.New())
