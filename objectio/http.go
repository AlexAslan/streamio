package objectio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/AlexAslan/streamio/objectio/providerkit"
	"github.com/AlexAslan/streamio/rangeio"
)

const (
	schemeHTTP   = "http"
	schemeHTTPS  = "https"
	maxRedirects = 5
	userAgent    = "streamio-objectio"
)

var (
	errTooManyRedirects = errors.New("objectio: too many redirects")
	errContentEncoding  = errors.New("objectio: response is content-encoded, which breaks byte ranges")
	errBadContentRange  = errors.New("objectio: cannot read the object size from the response")
)

// httpObject reads ranges of one object over HTTP, pinning the version it saw when it was opened.
type httpObject struct {
	client  *http.Client
	headers http.Header
	rawURL  string
	name    string
	version string
	size    int64
}

func openHTTP(ctx context.Context, u *url.URL, cfg config) (Opened, error) {
	if strings.EqualFold(u.Scheme, schemeHTTP) && !cfg.allowInsecure {
		return Opened{}, ErrInsecure
	}

	// A credential in a header would cross the network in the clear.
	if strings.EqualFold(u.Scheme, schemeHTTP) && len(cfg.headers) > 0 {
		return Opened{}, fmt.Errorf("%w: headers are sent only over https", ErrInsecure)
	}

	tr := providerkit.NewTransport(cfg.tls, cfg.workers)
	h := &httpObject{
		client:  &http.Client{Transport: tr, CheckRedirect: checkRedirect(cfg.allowInsecure, cfg.headers)},
		rawURL:  u.String(),
		name:    rangeio.Redact(u.String()),
		headers: cfg.headers,
	}
	if _, err := providerkit.WithRetry(ctx, func() (struct{}, error) { return struct{}{}, h.probe(ctx) }); err != nil {
		tr.CloseIdleConnections()
		return Opened{}, err
	}

	info := rangeio.Info{Name: h.name, Version: h.version, Size: h.size}
	return Opened{Reader: h, Info: info, Close: tr.CloseIdleConnections}, nil
}

func checkRedirect(allowInsecure bool, headers http.Header) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return errTooManyRedirects
		}
		if req.URL.Scheme == schemeHTTP && !allowInsecure {
			return ErrInsecure
		}
		// Go copies the first request's headers to a redirect, so a credential would follow it to another host,
		// port or scheme.
		if len(via) > 0 && !sameOrigin(req.URL, via[0].URL) {
			for name := range headers {
				req.Header.Del(name)
			}
		}
		return nil
	}
}

// sameOrigin reports whether a and b have the same scheme, host and port, ignoring case.
func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host)
}

// probe learns the object's size and version with a one-byte range request. A range request, unlike
// HEAD, works with presigned URLs, which are signed for GET only.
func (h *httpObject) probe(ctx context.Context) error {
	resp, err := h.do(ctx, 0, 1, "") //nolint:bodyclose // providerkit.DrainClose closes the body
	if err != nil {
		return h.wrap("open", 0, 1, 0, err)
	}
	defer providerkit.DrainClose(resp.Body)

	switch resp.StatusCode {
	case http.StatusPartialContent:
		size, ok := totalFromContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			return h.wrap("open", 0, 1, resp.StatusCode, errBadContentRange)
		}
		h.size = size
	case http.StatusRequestedRangeNotSatisfiable:
		// An empty object cannot satisfy any range.
		if size, ok := totalFromContentRange(resp.Header.Get("Content-Range")); !ok || size != 0 {
			return h.wrap("open", 0, 1, resp.StatusCode, errBadContentRange)
		}
		h.size = 0
	case http.StatusOK:
		// A server that ignores Range sends the whole object, which is only harmless when it is empty.
		if resp.ContentLength != 0 {
			return h.wrap("open", 0, 1, resp.StatusCode, rangeio.ErrRangeUnsupported)
		}
		h.size = 0
	default:
		return h.wrap("open", 0, 1, resp.StatusCode, statusErr(resp.StatusCode))
	}

	// A weak ETag cannot be used with If-Match, so such an object is read without a version pin.
	if etag := resp.Header.Get("ETag"); etag != "" && !strings.HasPrefix(etag, "W/") {
		h.version = etag
	}
	return nil
}

// ReadRange fetches length bytes at off, failing with rangeio.ErrVersionChanged if the object was replaced.
func (h *httpObject) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	resp, err := h.do(ctx, off, length, h.version)
	if err != nil {
		return nil, h.wrap("read", off, length, 0, err)
	}

	if verr := rangeio.ValidateRange(resp.StatusCode, resp.Header.Get("Content-Range"), off, length, h.size); verr != nil {
		retryAfter := providerkit.ParseRetryAfter(resp.Header.Get("Retry-After"))
		providerkit.DrainClose(resp.Body)
		reqErr := h.wrap("read", off, length, resp.StatusCode, verr)
		reqErr.RetryAfter = retryAfter
		return nil, reqErr
	}
	if enc := resp.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
		providerkit.DrainClose(resp.Body)
		return nil, h.wrap("read", off, length, resp.StatusCode, errContentEncoding)
	}
	return resp.Body, nil
}

// do sends one GET for length bytes at off; version, if set, makes the server refuse a changed object.
func (h *httpObject) do(ctx context.Context, off, length int64, version string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.rawURL, http.NoBody)
	if err != nil {
		return nil, providerkit.CleanErr(err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	req.Header.Set("User-Agent", userAgent)
	for name, values := range h.headers {
		req.Header[name] = slices.Clone(values)
	}
	if version != "" {
		req.Header.Set("If-Match", version)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, providerkit.CleanErr(err)
	}
	return resp, nil
}

func (h *httpObject) wrap(op string, off, length int64, status int, err error) *rangeio.RequestError {
	return &rangeio.RequestError{Op: op, Name: h.name, Off: off, Len: length, Status: status, Err: err}
}

func statusErr(status int) error {
	if err := rangeio.ErrorForStatus(status); err != nil {
		return err
	}
	return rangeio.ValidateRange(status, "", 0, 1, 1)
}

// totalFromContentRange returns the object size from "bytes a-b/N" or "bytes */N".
func totalFromContentRange(header string) (int64, bool) {
	_, total, found := strings.Cut(header, "/")
	if !found || !strings.HasPrefix(header, "bytes ") {
		return 0, false
	}
	size, err := strconv.ParseInt(strings.TrimSpace(total), 10, 64)
	if err != nil || size < 0 {
		return 0, false
	}
	return size, true
}
