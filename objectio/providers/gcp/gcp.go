// Package gcp reads gs:// objects on Google Cloud Storage.
package gcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providerkit"
	"github.com/AlexAslan/streamio/rangeio"
)

// listAttempts bounds the SDK's own retries of a GCS listing.
const listAttempts = 3

// New returns the provider for gs:// URLs, to pass to objectio.WithProviders.
//
//nolint:ireturn // the provider type is private; callers only need the interface
func New() objectio.Provider { return provider{} }

type provider struct{}

func (provider) Scheme() string { return "gs" }

func (provider) Open(ctx context.Context, u *url.URL, cfg objectio.Settings) (objectio.Opened, error) {
	return openGCS(ctx, u, cfg)
}

func (provider) List(ctx context.Context, rest string, cfg objectio.Settings) ([]objectio.Entry, error) {
	return listGCS(ctx, rest, cfg)
}

// gcsBucket is the part of a GCS bucket objectio uses, so tests can replace it.
type gcsBucket interface {
	attrs(ctx context.Context, key string) (size, generation int64, err error)
	// rangeReader returns the bytes [off, off+length) of one generation, and the size of that generation.
	rangeReader(ctx context.Context, key string, generation, off, length int64) (io.ReadCloser, int64, error)
	list(ctx context.Context, prefix string, yield func(objectio.Entry) bool) error
}

// sdkBucket is gcsBucket on the real SDK. Its own retries are off because rangeio retries.
type sdkBucket struct{ handle *storage.BucketHandle }

func (b sdkBucket) object(key string) *storage.ObjectHandle {
	return b.handle.Object(key).Retryer(storage.WithPolicy(storage.RetryNever))
}

func (b sdkBucket) attrs(ctx context.Context, key string) (int64, int64, error) {
	a, err := b.object(key).Attrs(ctx)
	if err != nil {
		return 0, 0, err //nolint:wrapcheck // wrapped by the caller with the object's name
	}
	return a.Size, a.Generation, nil
}

func (b sdkBucket) rangeReader(
	ctx context.Context, key string, generation, off, length int64,
) (io.ReadCloser, int64, error) {
	r, err := b.object(key).Generation(generation).NewRangeReader(ctx, off, length)
	if err != nil {
		return nil, 0, err //nolint:wrapcheck // wrapped by the caller with the object's name
	}
	return r, r.Attrs.Size, nil
}

func (b sdkBucket) list(ctx context.Context, prefix string, yield func(objectio.Entry) bool) error {
	// Listing is idempotent, so the SDK may retry it, but only a few times.
	handle := b.handle.Retryer(storage.WithMaxAttempts(listAttempts))
	it := handle.Objects(ctx, &storage.Query{Prefix: prefix})
	for {
		a, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return (&gcsObject{name: "gs://" + b.handle.BucketName()}).wrap("list", 0, 0, err)
		}
		if a.Name == "" { // a synthetic prefix entry, which only appears when a delimiter is set
			continue
		}
		if !yield(objectio.Entry{
			Name: a.Name, Size: a.Size, Version: strconv.FormatInt(a.Generation, 10), ModTime: a.Updated,
		}) {
			return nil
		}
	}
}

// gcsObject reads ranges of one GCS object, pinning the generation it saw when it was opened.
type gcsObject struct {
	bucket     gcsBucket
	key        string
	name       string
	size       int64
	generation int64
}

// newGCSClient builds a client from Application Default Credentials. A custom endpoint, such as an
// emulator, is used without credentials and over objectio's own transport, whose idle connections the
// returned func closes. The SDK owns the transport for real GCS, and its idle connections expire on their own.
func newGCSClient(ctx context.Context, cfg objectio.Settings) (*storage.Client, func(), error) {
	// The SDK sends everything to STORAGE_EMULATOR_HOST over plain http when it is set, whatever the options say.
	if host := os.Getenv("STORAGE_EMULATOR_HOST"); host != "" && !cfg.AllowInsecure &&
		!strings.HasPrefix(strings.ToLower(host), "https://") {
		return nil, nil, objectio.ErrInsecure
	}

	var (
		opts      []option.ClientOption
		closeIdle = func() {}
	)
	if cfg.Endpoint != "" {
		if strings.HasPrefix(strings.ToLower(cfg.Endpoint), "http://") && !cfg.AllowInsecure {
			return nil, nil, objectio.ErrInsecure
		}
		tr := providerkit.NewTransport(cfg.TLS, cfg.Workers)
		closeIdle = tr.CloseIdleConnections
		opts = append(opts,
			option.WithEndpoint(cfg.Endpoint), option.WithoutAuthentication(),
			option.WithHTTPClient(&http.Client{Transport: tr}))
	}
	if cfg.Anonymous && cfg.Endpoint == "" {
		opts = append(opts, option.WithoutAuthentication())
	}
	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		closeIdle()
		return nil, nil, fmt.Errorf("objectio: create GCS client: %w", providerkit.CleanErr(err))
	}
	return client, func() { _ = client.Close(); closeIdle() }, nil
}

func openGCS(ctx context.Context, u *url.URL, cfg objectio.Settings) (objectio.Opened, error) {
	bucket, key := u.Host, strings.TrimPrefix(u.Path, "/")
	if bucket == "" || key == "" {
		return objectio.Opened{}, providerkit.ErrInvalidURL
	}
	client, closeClient, err := newGCSClient(ctx, cfg)
	if err != nil {
		return objectio.Opened{}, err
	}
	op, err := openGCSWith(ctx, sdkBucket{client.Bucket(bucket)}, bucket, key)
	if err != nil {
		closeClient()
		return objectio.Opened{}, err
	}
	op.Close = closeClient
	return op, nil
}

func openGCSWith(ctx context.Context, b gcsBucket, bucket, key string) (objectio.Opened, error) {
	o := &gcsObject{bucket: b, key: key, name: rangeio.Redact("gs://" + bucket + "/" + key)}

	type attrs struct{ size, generation int64 }
	got, err := providerkit.WithRetry(ctx, func() (attrs, error) {
		size, generation, attrErr := b.attrs(ctx, key)
		if attrErr != nil {
			return attrs{}, o.wrap("open", 0, 0, attrErr)
		}
		return attrs{size, generation}, nil
	})
	if err != nil {
		return objectio.Opened{}, err
	}
	size, generation := got.size, got.generation
	o.size, o.generation = size, generation

	info := rangeio.Info{Name: o.name, Version: strconv.FormatInt(generation, 10), Size: size}
	return objectio.Opened{Reader: o, Info: info}, nil
}

// ReadRange fetches length bytes at off of the pinned generation. GCS answers a replaced object with
// "not found" for the old generation, which is reported as rangeio.ErrVersionChanged.
func (o *gcsObject) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	body, size, err := o.bucket.rangeReader(ctx, o.key, o.generation, off, length)
	if err != nil {
		reqErr := o.wrap("read", off, length, err)
		if errors.Is(reqErr.Err, rangeio.ErrNotFound) {
			reqErr.Err = rangeio.ErrVersionChanged
		}
		return nil, reqErr
	}
	if size != o.size {
		providerkit.DrainClose(body)
		return nil, o.wrap("read", off, length, rangeio.ErrVersionChanged)
	}
	return body, nil
}

// wrap turns an SDK error into a rangeio.RequestError, using the HTTP status to pick the sentinel so that
// rangeio retries only what is worth retrying.
func (o *gcsObject) wrap(op string, off, length int64, err error) *rangeio.RequestError {
	reqErr := &rangeio.RequestError{Op: op, Name: o.name, Off: off, Len: length, Err: providerkit.CleanErr(err)}
	status := 0
	var apiErr *googleapi.Error
	switch {
	case errors.Is(err, storage.ErrObjectNotExist):
		status = http.StatusNotFound
	case errors.As(err, &apiErr):
		status = apiErr.Code
		reqErr.RetryAfter = providerkit.ParseRetryAfter(apiErr.Header.Get("Retry-After"))
	}
	reqErr.Status = status
	if sentinel := rangeio.ErrorForStatus(status); sentinel != nil {
		reqErr.Err = sentinel
	}
	if status == http.StatusRequestedRangeNotSatisfiable {
		reqErr.Err = rangeio.ErrRangeUnsupported
	}
	return reqErr
}

// listGCS lists the objects matching a gs:// pattern, given the part after "gs://".
func listGCS(ctx context.Context, rest string, cfg objectio.Settings) ([]objectio.Entry, error) {
	bucket, keyPattern, _ := strings.Cut(rest, "/")
	if bucket == "" {
		return nil, providerkit.ErrInvalidURL
	}
	client, closeClient, err := newGCSClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer closeClient()
	return providerkit.WithURLs(providerkit.WithRetry(ctx, func() ([]objectio.Entry, error) {
		return providerkit.MatchEntries(ctx, sdkBucket{client.Bucket(bucket)}.list, keyPattern, cfg.MaxKeys)
	}))("gs://" + bucket + "/")
}
