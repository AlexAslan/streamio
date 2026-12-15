//go:build !objectio_no_azure

package objectio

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

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"

	"github.com/AlexAslan/streamio/rangeio"
)

var errAzure = errors.New("azure error")

// azContainer is the part of an Azure container objectio uses, so tests can replace it.
type azContainer interface {
	attrs(ctx context.Context, key string) (size int64, etag string, err error)
	// rangeReader returns the bytes [off, off+length) of the blob if its ETag still matches, plus the blob's size.
	rangeReader(ctx context.Context, key, etag string, off, length int64) (io.ReadCloser, int64, error)
	list(ctx context.Context, prefix string, yield func(Entry) bool) error
}

// sdkContainer is azContainer on the real SDK.
type sdkContainer struct {
	client    *azblob.Client
	container string
}

func (c sdkContainer) attrs(ctx context.Context, key string) (int64, string, error) {
	props, err := c.client.ServiceClient().NewContainerClient(c.container).NewBlobClient(key).GetProperties(ctx, nil)
	if err != nil {
		return 0, "", err //nolint:wrapcheck // wrapped by the caller with the object's name
	}
	size := int64(0)
	if props.ContentLength != nil {
		size = *props.ContentLength
	}
	return size, etagString(props.ETag), nil
}

func (c sdkContainer) rangeReader(
	ctx context.Context, key, etag string, off, length int64,
) (io.ReadCloser, int64, error) {
	opts := &azblob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: off, Count: length}}
	if etag != "" {
		match := azcore.ETag(etag)
		opts.AccessConditions = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: &match},
		}
	}
	resp, err := c.client.DownloadStream(ctx, c.container, key, opts)
	if err != nil {
		return nil, 0, err //nolint:wrapcheck // wrapped by the caller with the object's name
	}
	_, total, _ := strings.Cut(derefString(resp.ContentRange), "/")
	size, parseErr := strconv.ParseInt(total, 10, 64)
	if parseErr != nil {
		size = -1
	}
	return resp.Body, size, nil
}

func (c sdkContainer) list(ctx context.Context, prefix string, yield func(Entry) bool) error {
	pager := c.client.NewListBlobsFlatPager(c.container, &azblob.ListBlobsFlatOptions{Prefix: &prefix})
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return (&azureObject{name: "azblob://" + c.container}).wrap("list", 0, 0, err)
		}
		for _, item := range page.Segment.BlobItems {
			if item == nil || item.Name == nil || item.Properties == nil {
				continue
			}
			entry := Entry{Name: *item.Name, Version: etagString(item.Properties.ETag)}
			if item.Properties.ContentLength != nil {
				entry.Size = *item.Properties.ContentLength
			}
			if item.Properties.LastModified != nil {
				entry.ModTime = *item.Properties.LastModified
			}
			if !yield(entry) {
				return nil
			}
		}
	}
	return nil
}

func etagString(e *azcore.ETag) string {
	if e == nil {
		return ""
	}
	return string(*e)
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// newAzureClient builds a client for account. Credentials come from AZURE_STORAGE_KEY (a shared key for
// that account) if set, otherwise from the Azure default credential chain. A custom endpoint, such as an
// emulator, replaces https://<account>.blob.core.windows.net/ and uses objectio's own transport.
func newAzureClient(account string, cfg config) (*azblob.Client, func(), error) {
	serviceURL := "https://" + account + ".blob.core.windows.net/"
	closeIdle := func() {}
	opts := &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{
		Retry: policy.RetryOptions{MaxRetries: -1}, // rangeio retries
	}}
	if cfg.endpoint != "" {
		if strings.HasPrefix(strings.ToLower(cfg.endpoint), "http://") && !cfg.allowInsecure {
			return nil, nil, ErrInsecure
		}
		serviceURL = cfg.endpoint
		tr := newTransport(cfg)
		closeIdle = tr.CloseIdleConnections
		opts.Transport = &http.Client{Transport: tr}
		opts.InsecureAllowCredentialWithHTTP = true
	}

	var (
		client *azblob.Client
		err    error
	)
	if key := os.Getenv("AZURE_STORAGE_KEY"); key != "" {
		var cred *azblob.SharedKeyCredential
		if cred, err = azblob.NewSharedKeyCredential(account, key); err == nil {
			client, err = azblob.NewClientWithSharedKeyCredential(serviceURL, cred, opts)
		}
	} else {
		var cred *azidentity.DefaultAzureCredential
		if cred, err = azidentity.NewDefaultAzureCredential(nil); err == nil {
			client, err = azblob.NewClient(serviceURL, cred, opts)
		}
	}
	if err != nil {
		closeIdle()
		return nil, nil, fmt.Errorf("objectio: create Azure client: %w", cleanErr(err))
	}
	return client, closeIdle, nil
}

// azureRef names a blob as azblob://account/container/key.
type azureRef struct{ account, container, key string }

func splitAzure(rest string) (azureRef, bool) {
	var ref azureRef
	ref.account, rest, _ = strings.Cut(rest, "/")
	ref.container, ref.key, _ = strings.Cut(rest, "/")
	return ref, ref.account != "" && ref.container != ""
}

// azureObject reads ranges of one blob, pinning the ETag it saw when it was opened.
type azureObject struct {
	container azContainer
	key       string
	name      string
	version   string
	size      int64
}

func openAzure(ctx context.Context, u *url.URL, cfg config) (*Object, error) {
	ref, ok := splitAzure(u.Host + u.Path)
	if !ok || ref.key == "" {
		return nil, errInvalidURL
	}
	client, closeIdle, err := newAzureClient(ref.account, cfg)
	if err != nil {
		return nil, err
	}
	obj, err := openAzureWith(ctx, sdkContainer{client, ref.container}, ref.account+"/"+ref.container, ref.key, cfg)
	if err != nil {
		closeIdle()
		return nil, err
	}
	obj.closeIdle = closeIdle
	return obj, nil
}

func openAzureWith(ctx context.Context, c azContainer, where, key string, cfg config) (*Object, error) {
	o := &azureObject{container: c, key: key, name: rangeio.Redact("azblob://" + where + "/" + key)}

	type attrs struct {
		etag string
		size int64
	}
	got, err := withRetry(ctx, func() (attrs, error) {
		size, etag, attrErr := c.attrs(ctx, key)
		if attrErr != nil {
			return attrs{}, o.wrap("open", 0, 0, attrErr)
		}
		return attrs{etag, size}, nil
	})
	if err != nil {
		return nil, err
	}
	size, etag := got.size, got.etag
	o.size, o.version = size, etag

	info := rangeio.Info{Name: o.name, Version: etag, Size: size}
	ropts := append([]rangeio.Option{rangeio.WithWorkers(cfg.workers)}, cfg.reader...)
	ra, err := rangeio.New(ctx, info, o, ropts...)
	if err != nil {
		return nil, fmt.Errorf("objectio: %w", err)
	}
	return &Object{ReaderAt: ra, info: info}, nil
}

// ReadRange fetches length bytes at off, failing with rangeio.ErrVersionChanged if the blob was replaced.
func (o *azureObject) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	body, size, err := o.container.rangeReader(ctx, o.key, o.version, off, length)
	if err != nil {
		return nil, o.wrap("read", off, length, err)
	}
	if size != o.size {
		drainClose(body)
		return nil, o.wrap("read", off, length, rangeio.ErrVersionChanged)
	}
	return body, nil
}

// wrap turns an SDK error into a rangeio.RequestError, using the HTTP status to pick the sentinel so that
// rangeio retries only what is worth retrying.
func (o *azureObject) wrap(op string, off, length int64, err error) *rangeio.RequestError {
	reqErr := &rangeio.RequestError{Op: op, Name: o.name, Off: off, Len: length, Err: cleanErr(err)}
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		reqErr.Status = respErr.StatusCode
		// The SDK's message quotes the request URL, so only its error code is kept.
		reqErr.Err = fmt.Errorf("%w %q", errAzure, respErr.ErrorCode)
		if respErr.RawResponse != nil {
			reqErr.RetryAfter = parseRetryAfter(respErr.RawResponse.Header.Get("Retry-After"))
		}
		if sentinel := rangeio.ErrorForStatus(reqErr.Status); sentinel != nil {
			reqErr.Err = sentinel
		}
		if reqErr.Status == http.StatusRequestedRangeNotSatisfiable {
			reqErr.Err = rangeio.ErrRangeUnsupported
		}
	}
	return reqErr
}

// listAzure lists the blobs of an azblob:// pattern; rest is everything after the scheme.
func listAzure(ctx context.Context, rest string, cfg config) ([]Entry, error) {
	ref, ok := splitAzure(rest)
	if !ok {
		return nil, errInvalidURL
	}
	client, closeIdle, clientErr := newAzureClient(ref.account, cfg)
	if clientErr != nil {
		return nil, clientErr
	}
	defer closeIdle()
	return withURLs(withRetry(ctx, func() ([]Entry, error) {
		return matchEntries(ctx, sdkContainer{client, ref.container}.list, ref.key, cfg.maxKeys)
	}))("azblob://" + ref.account + "/" + ref.container + "/")
}
