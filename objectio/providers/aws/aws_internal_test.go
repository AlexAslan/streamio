package aws

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providerkit"
	"github.com/AlexAslan/streamio/rangeio"
)

// fakeS3 is an in-memory bucket that honours Range and If-Match.
type fakeS3 struct {
	objects  map[string][]byte
	lastIn   *s3.GetObjectInput
	getErr   error
	etag     string
	headErrs []error // returned, in order, before HeadObject succeeds
	heads    int
	pageSize int
	gets     int
	mu       sync.Mutex
}

func (f *fakeS3) HeadObject(
	_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options),
) (*s3.HeadObjectOutput, error) {
	f.mu.Lock()
	f.heads++
	if len(f.headErrs) > 0 {
		err := f.headErrs[0]
		f.headErrs = f.headErrs[1:]
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()
	data, ok := f.objects[aws.ToString(in.Key)]
	if !ok {
		return nil, respErr(http.StatusNotFound)
	}
	return &s3.HeadObjectOutput{ContentLength: aws.Int64(int64(len(data))), ETag: aws.String(f.etag)}, nil
}

func (f *fakeS3) GetObject(
	_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	f.mu.Lock()
	f.gets++
	f.lastIn = in
	f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	if in.IfMatch != nil && aws.ToString(in.IfMatch) != f.etag {
		return nil, respErr(http.StatusPreconditionFailed)
	}
	data := f.objects[aws.ToString(in.Key)]
	var from, to int
	if _, err := fmt.Sscanf(aws.ToString(in.Range), "bytes=%d-%d", &from, &to); err != nil {
		return nil, err
	}
	to = min(to, len(data)-1)
	return &s3.GetObjectOutput{
		Body:         io.NopCloser(bytes.NewReader(data[from : to+1])),
		ContentRange: aws.String(fmt.Sprintf("bytes %d-%d/%d", from, to, len(data))),
	}, nil
}

func (f *fakeS3) ListObjectsV2(
	_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, aws.ToString(in.Prefix)) && k > aws.ToString(in.ContinuationToken) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := &s3.ListObjectsV2Output{}
	if f.pageSize > 0 && len(keys) > f.pageSize {
		keys = keys[:f.pageSize]
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(keys[len(keys)-1])
	}
	for _, k := range keys {
		out.Contents = append(out.Contents, types.Object{
			Key: aws.String(k), Size: aws.Int64(int64(len(f.objects[k]))), ETag: aws.String(f.etag),
		})
	}
	return out, nil
}

func respErr(status int) error {
	return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status, Header: http.Header{}}},
		Err:      errFake,
	}}
}

func newFake(data string) *fakeS3 {
	return &fakeS3{objects: map[string][]byte{"dir/obj.ndjson": []byte(data)}, etag: `"abc"`}
}

func TestOpenS3With_ReadsWholeObject(t *testing.T) {
	t.Parallel()
	data := strings.Repeat("0123456789", 1000)
	f := newFake(data)
	cfg := objectio.Settings{}

	obj, err := openObj(t.Context(), f, "dir/obj.ndjson", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = obj.Close() })

	assert.Equal(t, "s3://bkt/dir/obj.ndjson", obj.Info().Name)
	assert.Equal(t, int64(len(data)), obj.Info().Size)
	assert.Equal(t, `"abc"`, obj.Info().Version)

	got := make([]byte, 20)
	n, err := obj.ReadAt(got, 5)
	require.NoError(t, err)
	assert.Equal(t, 20, n)
	assert.Equal(t, data[5:25], string(got))
	assert.Equal(t, `"abc"`, aws.ToString(f.lastIn.IfMatch), "reads pin the version")
}

func TestOpenS3With_Errors(t *testing.T) {
	t.Parallel()
	cfg := objectio.Settings{}

	t.Run("missing object", func(t *testing.T) {
		t.Parallel()
		_, openErr := openObj(t.Context(), newFake("x"), "nope", cfg)
		require.ErrorIs(t, openErr, rangeio.ErrNotFound)
	})

	t.Run("version changed", func(t *testing.T) {
		t.Parallel()
		f := newFake(strings.Repeat("a", 100))
		obj, openErr := openObj(t.Context(), f, "dir/obj.ndjson", cfg)
		require.NoError(t, openErr)
		t.Cleanup(func() { _ = obj.Close() })
		f.etag = `"other"`
		_, readErr := obj.ReadAt(make([]byte, 10), 0)
		require.ErrorIs(t, readErr, rangeio.ErrVersionChanged)
	})

	t.Run("permission", func(t *testing.T) {
		t.Parallel()
		f := newFake("x")
		f.getErr = respErr(http.StatusForbidden)
		obj, openErr := openObj(t.Context(), f, "dir/obj.ndjson", cfg)
		require.NoError(t, openErr)
		t.Cleanup(func() { _ = obj.Close() })
		_, readErr := obj.ReadAt(make([]byte, 1), 0)
		require.ErrorIs(t, readErr, rangeio.ErrPermission)
		assert.Equal(t, 1, f.gets, "a permission error is not retried")
	})
}

func TestS3Lister_Paginates(t *testing.T) {
	t.Parallel()
	f := &fakeS3{objects: map[string][]byte{}, etag: `"e"`, pageSize: 2}
	for _, k := range []string{"logs/a.json", "logs/b.json", "logs/c.json", "logs/d.csv", "logs/", "other/x.json"} {
		f.objects[k] = []byte("x")
	}

	got, err := providerkit.MatchEntries(t.Context(), s3Lister(f, "bkt"), "logs/*.json", 0)
	require.NoError(t, err)
	names := make([]string, 0, len(got))
	for _, e := range got {
		names = append(names, e.Name)
	}
	sort.Strings(names)
	assert.Equal(t, []string{"logs/a.json", "logs/b.json", "logs/c.json"}, names)
}

func TestNewS3Client_RefusesPlainHTTPEndpoint(t *testing.T) {
	t.Parallel()
	cfg := objectio.Settings{Endpoint: "http://localhost:4566"}
	_, _, err := newS3Client(t.Context(), cfg)
	require.ErrorIs(t, err, objectio.ErrInsecure)
}

func TestOpenS3With_RetriesTheProbe(t *testing.T) {
	t.Parallel()
	cfg := objectio.Settings{}

	f := newFake("0123456789")
	f.headErrs = []error{respErr(http.StatusServiceUnavailable), respErr(http.StatusInternalServerError)}
	obj, err := openObj(t.Context(), f, "dir/obj.ndjson", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = obj.Close() })
	assert.Equal(t, 3, f.heads)

	f = newFake("0123456789")
	f.headErrs = []error{respErr(http.StatusForbidden)}
	_, err = openObj(t.Context(), f, "dir/obj.ndjson", cfg)
	require.ErrorIs(t, err, rangeio.ErrPermission)
	assert.Equal(t, 1, f.heads, "a forbidden object is not retried")
}

var errFake = errors.New("fake failure")

// object adapts what the provider opens to a ReaderAt, as objectio.Open does.
type object struct {
	*rangeio.ReaderAt

	info rangeio.Info
}

func (o *object) Info() rangeio.Info { return o.info }

func openObj(ctx context.Context, api s3API, key string, _ objectio.Settings) (*object, error) {
	op, err := openS3With(ctx, api, "bkt", key)
	if err != nil {
		return nil, err
	}
	ra, err := rangeio.New(ctx, op.Info, op.Reader)
	if err != nil {
		return nil, err
	}
	return &object{ReaderAt: ra, info: op.Info}, nil
}

func TestNewS3Client_RefusesPlainHTTPEndpointFromTheEnvironment(t *testing.T) {
	t.Setenv("AWS_ENDPOINT_URL", "http://localhost:4566")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "k")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "s")

	_, _, err := newS3Client(t.Context(), objectio.Settings{})
	require.ErrorIs(t, err, objectio.ErrInsecure)

	_, closeIdle, err := newS3Client(t.Context(), objectio.Settings{AllowInsecure: true})
	require.NoError(t, err)
	closeIdle()
}
