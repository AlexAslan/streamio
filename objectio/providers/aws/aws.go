// Package aws reads s3:// objects, on Amazon S3 or an S3-compatible service.
package aws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providerkit"
	"github.com/AlexAslan/streamio/rangeio"
)

// New returns the provider for s3:// URLs, to pass to objectio.WithProviders.
//
//nolint:ireturn // the provider type is private; callers only need the interface
func New() objectio.Provider { return provider{} }

type provider struct{}

func (provider) Scheme() string { return "s3" }

func (provider) Open(ctx context.Context, u *url.URL, cfg objectio.Settings) (objectio.Opened, error) {
	return openS3(ctx, u, cfg)
}

func (provider) List(ctx context.Context, rest string, cfg objectio.Settings) ([]objectio.Entry, error) {
	return listS3(ctx, rest, cfg)
}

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
func newS3Client(ctx context.Context, cfg objectio.Settings) (*s3.Client, func(), error) {
	if strings.HasPrefix(strings.ToLower(cfg.Endpoint), "http://") && !cfg.AllowInsecure {
		return nil, nil, objectio.ErrInsecure
	}

	tr := providerkit.NewTransport(cfg.TLS, cfg.Workers)
	httpClient := &http.Client{Transport: tr}
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithHTTPClient(httpClient),
		awsconfig.WithRetryer(func() awssdk.Retryer { return awssdk.NopRetryer{} }),
	}
	if cfg.Anonymous {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(awssdk.AnonymousCredentials{}))
	}
	if cfg.Region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(cfg.Region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("objectio: load AWS config: %w", err)
	}

	// AWS_ENDPOINT_URL and the shared config can name an endpoint too, and must meet the same rule.
	if awsCfg.BaseEndpoint != nil && providerkit.InsecureEndpoint(*awsCfg.BaseEndpoint) && !cfg.AllowInsecure {
		tr.CloseIdleConnections()
		return nil, nil, objectio.ErrInsecure
	}

	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.PathStyle
		if cfg.Endpoint != "" {
			o.BaseEndpoint = awssdk.String(cfg.Endpoint)
		}
	}), tr.CloseIdleConnections, nil
}

func openS3(ctx context.Context, u *url.URL, cfg objectio.Settings) (objectio.Opened, error) {
	bucket, key := u.Host, strings.TrimPrefix(u.Path, "/")
	if bucket == "" || key == "" {
		return objectio.Opened{}, providerkit.ErrInvalidURL
	}
	client, closeIdle, err := newS3Client(ctx, cfg)
	if err != nil {
		return objectio.Opened{}, err
	}
	op, err := openS3With(ctx, client, bucket, key)
	if err != nil {
		closeIdle()
		return objectio.Opened{}, err
	}
	op.Close = closeIdle
	return op, nil
}

func openS3With(ctx context.Context, api s3API, bucket, key string) (objectio.Opened, error) {
	o := &s3Object{api: api, bucket: bucket, key: key, name: rangeio.Redact("s3://" + bucket + "/" + key)}

	head, err := providerkit.WithRetry(ctx, func() (*s3.HeadObjectOutput, error) {
		out, headErr := api.HeadObject(ctx, &s3.HeadObjectInput{Bucket: awssdk.String(bucket), Key: awssdk.String(key)})
		if headErr != nil {
			return nil, o.wrap("open", 0, 0, headErr)
		}
		return out, nil
	})
	if err != nil {
		return objectio.Opened{}, err
	}
	o.size = awssdk.ToInt64(head.ContentLength)
	// S3 ETags are strong, but a weak one cannot be used with If-Match, so it is not pinned.
	if etag := awssdk.ToString(head.ETag); !strings.HasPrefix(etag, "W/") {
		o.version = etag
	}

	return objectio.Opened{Reader: o, Info: rangeio.Info{Name: o.name, Version: o.version, Size: o.size}}, nil
}

// ReadRange fetches length bytes at off, failing with rangeio.ErrVersionChanged if the object was replaced.
func (o *s3Object) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	in := &s3.GetObjectInput{
		Bucket: awssdk.String(o.bucket),
		Key:    awssdk.String(o.key),
		Range:  awssdk.String(fmt.Sprintf("bytes=%d-%d", off, off+length-1)),
	}
	if o.version != "" {
		in.IfMatch = awssdk.String(o.version)
	}
	out, err := o.api.GetObject(ctx, in)
	if err != nil {
		return nil, o.wrap("read", off, length, err)
	}
	contentRange := awssdk.ToString(out.ContentRange)
	if verr := rangeio.ValidateRange(http.StatusPartialContent, contentRange, off, length, o.size); verr != nil {
		providerkit.DrainClose(out.Body)
		return nil, o.wrap("read", off, length, verr)
	}
	return out.Body, nil
}

// wrap turns an SDK error into a rangeio.RequestError, using the HTTP status to pick the sentinel so that
// rangeio retries only what is worth retrying.
func (o *s3Object) wrap(op string, off, length int64, err error) *rangeio.RequestError {
	reqErr := &rangeio.RequestError{Op: op, Name: o.name, Off: off, Len: length, Err: providerkit.CleanErr(err)}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		reqErr.Status = respErr.HTTPStatusCode()
		if sentinel := rangeio.ErrorForStatus(reqErr.Status); sentinel != nil {
			reqErr.Err = sentinel
		}
		if reqErr.Status == http.StatusRequestedRangeNotSatisfiable {
			reqErr.Err = rangeio.ErrRangeUnsupported
		}
		reqErr.RetryAfter = providerkit.ParseRetryAfter(respErr.HTTPResponse().Header.Get("Retry-After"))
	}
	return reqErr
}

// s3Lister lists every key under prefix, following continuation tokens.
func s3Lister(api s3API, bucket string) providerkit.Lister {
	return func(ctx context.Context, prefix string, yield func(objectio.Entry) bool) error {
		pages := s3.NewListObjectsV2Paginator(api, &s3.ListObjectsV2Input{
			Bucket: awssdk.String(bucket),
			Prefix: awssdk.String(prefix),
		})
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return (&s3Object{name: "s3://" + bucket}).wrap("list", 0, 0, err)
			}
			for i := range page.Contents {
				obj := &page.Contents[i]
				entry := objectio.Entry{
					Name:    awssdk.ToString(obj.Key),
					Size:    awssdk.ToInt64(obj.Size),
					Version: awssdk.ToString(obj.ETag),
					ModTime: awssdk.ToTime(obj.LastModified),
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
func listS3(ctx context.Context, rest string, cfg objectio.Settings) ([]objectio.Entry, error) {
	bucket, keyPattern, _ := strings.Cut(rest, "/")
	if bucket == "" {
		return nil, providerkit.ErrInvalidURL
	}
	client, closeIdle, clientErr := newS3Client(ctx, cfg)
	if clientErr != nil {
		return nil, clientErr
	}
	defer closeIdle()
	return providerkit.WithURLs(providerkit.WithRetry(ctx, func() ([]objectio.Entry, error) {
		return providerkit.MatchEntries(ctx, s3Lister(client, bucket), keyPattern, cfg.MaxKeys)
	}))("s3://" + bucket + "/")
}
