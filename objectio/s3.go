//go:build !objectio_no_s3

package objectio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/AlexAslan/streamio/rangeio"
)

// s3API is the part of the S3 client objectio uses, so tests can replace it.
type s3API interface {
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, opts ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(
		ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options),
	) (*s3.ListObjectsV2Output, error)
}

// s3Object reads ranges of one S3 object, pinning the ETag it saw when it was opened.
type s3Object struct {
	api     s3API
	bucket  string
	key     string
	name    string
	version string
	size    int64
}

// newS3Client builds a client from the SDK's default credential chain. The SDK's own retries are off
// because rangeio retries, and counting both would multiply the attempts.
func newS3Client(ctx context.Context, cfg config) (*s3.Client, func(), error) {
	if strings.HasPrefix(strings.ToLower(cfg.endpoint), "http://") && !cfg.allowInsecure {
		return nil, nil, ErrInsecure
	}

	tr := newTransport(cfg)
	httpClient := &http.Client{Transport: tr}
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(httpClient),
		awsconfig.WithRetryer(func() aws.Retryer { return aws.NopRetryer{} }),
	}
	if cfg.region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(cfg.region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("objectio: load AWS config: %w", err)
	}

	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.pathStyle
		if cfg.endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.endpoint)
		}
	}), tr.CloseIdleConnections, nil
}

func openS3(ctx context.Context, u *url.URL, cfg config) (*Object, error) {
	bucket, key := u.Host, strings.TrimPrefix(u.Path, "/")
	if bucket == "" || key == "" {
		return nil, errInvalidURL
	}
	client, closeIdle, err := newS3Client(ctx, cfg)
	if err != nil {
		return nil, err
	}
	obj, err := openS3With(ctx, client, bucket, key, cfg)
	if err != nil {
		closeIdle()
		return nil, err
	}
	obj.closeIdle = closeIdle
	return obj, nil
}

func openS3With(ctx context.Context, api s3API, bucket, key string, cfg config) (*Object, error) {
	o := &s3Object{api: api, bucket: bucket, key: key, name: rangeio.Redact("s3://" + bucket + "/" + key)}

	head, err := withRetry(ctx, func() (*s3.HeadObjectOutput, error) {
		out, headErr := api.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if headErr != nil {
			return nil, o.wrap("open", 0, 0, headErr)
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	o.size = aws.ToInt64(head.ContentLength)
	// S3 ETags are strong, but a weak one cannot be used with If-Match, so it is not pinned.
	if etag := aws.ToString(head.ETag); !strings.HasPrefix(etag, "W/") {
		o.version = etag
	}

	info := rangeio.Info{Name: o.name, Version: o.version, Size: o.size}
	ropts := append([]rangeio.Option{rangeio.WithWorkers(cfg.workers)}, cfg.reader...)
	ra, err := rangeio.New(ctx, info, o, ropts...)
	if err != nil {
		return nil, fmt.Errorf("objectio: %w", err)
	}
	return &Object{ReaderAt: ra, info: info}, nil
}

// ReadRange fetches length bytes at off, failing with rangeio.ErrVersionChanged if the object was replaced.
func (o *s3Object) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	in := &s3.GetObjectInput{
		Bucket: aws.String(o.bucket),
		Key:    aws.String(o.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", off, off+length-1)),
	}
	if o.version != "" {
		in.IfMatch = aws.String(o.version)
	}
	out, err := o.api.GetObject(ctx, in)
	if err != nil {
		return nil, o.wrap("read", off, length, err)
	}
	contentRange := aws.ToString(out.ContentRange)
	if verr := rangeio.ValidateRange(http.StatusPartialContent, contentRange, off, length, o.size); verr != nil {
		drainClose(out.Body)
		return nil, o.wrap("read", off, length, verr)
	}
	return out.Body, nil
}

// wrap turns an SDK error into a rangeio.RequestError, using the HTTP status to pick the sentinel so that
// rangeio retries only what is worth retrying.
func (o *s3Object) wrap(op string, off, length int64, err error) *rangeio.RequestError {
	reqErr := &rangeio.RequestError{Op: op, Name: o.name, Off: off, Len: length, Err: cleanErr(err)}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		reqErr.Status = respErr.HTTPStatusCode()
		if sentinel := rangeio.ErrorForStatus(reqErr.Status); sentinel != nil {
			reqErr.Err = sentinel
		}
		if reqErr.Status == http.StatusRequestedRangeNotSatisfiable {
			reqErr.Err = rangeio.ErrRangeUnsupported
		}
		reqErr.RetryAfter = parseRetryAfter(respErr.HTTPResponse().Header.Get("Retry-After"))
	}
	return reqErr
}

// s3Lister lists every key under prefix, following continuation tokens.
func s3Lister(api s3API, bucket string) lister {
	return func(ctx context.Context, prefix string, yield func(Entry) bool) error {
		pages := s3.NewListObjectsV2Paginator(api, &s3.ListObjectsV2Input{
			Bucket: aws.String(bucket),
			Prefix: aws.String(prefix),
		})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return (&s3Object{name: "s3://" + bucket}).wrap("list", 0, 0, err)
			}
			for i := range page.Contents {
				obj := &page.Contents[i]
				entry := Entry{
					Name:    aws.ToString(obj.Key),
					Size:    aws.ToInt64(obj.Size),
					Version: aws.ToString(obj.ETag),
					ModTime: aws.ToTime(obj.LastModified),
				}
				if !yield(entry) {
					return nil
				}
			}
		}
		return nil
	}
}

// listS3 lists the objects of an s3:// pattern; rest is everything after the scheme.
func listS3(ctx context.Context, rest string, cfg config) ([]Entry, error) {
	bucket, keyPattern, _ := strings.Cut(rest, "/")
	if bucket == "" {
		return nil, errInvalidURL
	}
	client, closeIdle, clientErr := newS3Client(ctx, cfg)
	if clientErr != nil {
		return nil, clientErr
	}
	defer closeIdle()
	return withURLs(withRetry(ctx, func() ([]Entry, error) {
		return matchEntries(ctx, s3Lister(client, bucket), keyPattern, cfg.maxKeys)
	}))("s3://" + bucket + "/")
}
