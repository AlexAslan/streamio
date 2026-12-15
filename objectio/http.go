package objectio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/AlexAslan/streamio/rangeio"
)

const (
	schemeHTTP        = "http"
	schemeHTTPS       = "https"
	maxRedirects      = 5
	dialTimeout       = 10 * time.Second
	headerTimeout     = 30 * time.Second
	idleConnTimeout   = 90 * time.Second
	minIdleConns      = 4
	connsPerWorker    = 2
	errBodyLimit      = 4 << 10
	userAgent         = "streamio-objectio"
	retryAfterDefault = time.Duration(0)
)

var (
	errTooManyRedirects = errors.New("objectio: too many redirects")
	errContentEncoding  = errors.New("objectio: response is content-encoded, which breaks byte ranges")
	errBadContentRange  = errors.New("objectio: cannot read the object size from the response")
)

// httpObject reads ranges of one object over HTTP, pinning the version it saw when it was opened.
type httpObject struct {
	client  *http.Client
	rawURL  string
	name    string
	version string
	size    int64
}

func openHTTP(ctx context.Context, u *url.URL, cfg config) (*Object, error) {
	if strings.EqualFold(u.Scheme, schemeHTTP) && !cfg.allowInsecure {
		return nil, ErrInsecure
	}

	tr := newTransport(cfg)
	h := &httpObject{
		client: &http.Client{Transport: tr, CheckRedirect: checkRedirect(cfg.allowInsecure)},
		rawURL: u.String(),
		name:   rangeio.Redact(u.String()),
	}
	if _, err := withRetry(ctx, func() (struct{}, error) { return struct{}{}, h.probe(ctx) }); err != nil {
		tr.CloseIdleConnections()
		return nil, err
	}

	info := rangeio.Info{Name: h.name, Version: h.version, Size: h.size}
	ropts := append([]rangeio.Option{rangeio.WithWorkers(cfg.workers)}, cfg.reader...)
	ra, err := rangeio.New(ctx, info, h, ropts...)
	if err != nil {
		tr.CloseIdleConnections()
		return nil, fmt.Errorf("objectio: %w", err)
	}
	return &Object{ReaderAt: ra, closeIdle: tr.CloseIdleConnections, info: info}, nil
}

// newTransport builds a transport with TLS verification on, timeouts set, content decoding off (it would
// break byte ranges) and enough idle connections that every worker can keep one.
func newTransport(cfg config) *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: dialTimeout}).DialContext,
		TLSClientConfig:       cfg.tls,
		TLSHandshakeTimeout:   dialTimeout,
		ResponseHeaderTimeout: headerTimeout,
		IdleConnTimeout:       idleConnTimeout,
		MaxIdleConnsPerHost:   max(minIdleConns, connsPerWorker*cfg.workers),
		DisableCompression:    true,
		ForceAttemptHTTP2:     true,
	}
}

func checkRedirect(allowInsecure bool) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return errTooManyRedirects
		}
		if req.URL.Scheme == schemeHTTP && !allowInsecure {
			return ErrInsecure
		}
		return nil
	}
}

// probe learns the object's size and version with a one-byte range request. A range request, unlike
// HEAD, works with presigned URLs, which are signed for GET only.
func (h *httpObject) probe(ctx context.Context) error {
	resp, err := h.do(ctx, 0, 1, "")
	if err != nil {
		return h.wrap("open", 0, 1, 0, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, errBodyLimit))
		_ = resp.Body.Close()
	}()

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
		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
		drainClose(resp.Body)
		reqErr := h.wrap("read", off, length, resp.StatusCode, verr)
		reqErr.RetryAfter = retryAfter
		return nil, reqErr
	}
	if enc := resp.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
		drainClose(resp.Body)
		return nil, h.wrap("read", off, length, resp.StatusCode, errContentEncoding)
	}
	return resp.Body, nil
}

// do sends one GET for length bytes at off; version, if set, makes the server refuse a changed object.
func (h *httpObject) do(ctx context.Context, off, length int64, version string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.rawURL, http.NoBody)
	if err != nil {
		return nil, cleanErr(err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	req.Header.Set("User-Agent", userAgent)
	if version != "" {
		req.Header.Set("If-Match", version)
	}

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, cleanErr(err)
	}
	return resp, nil
}

func (h *httpObject) wrap(op string, off, length int64, status int, err error) *rangeio.RequestError {
	return &rangeio.RequestError{Op: op, Name: h.name, Off: off, Len: length, Status: status, Err: err}
}

// cleanErr removes the request URL, which may hold a signature, from an error from net/http.
func cleanErr(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s: %w", strings.ToLower(urlErr.Op), urlErr.Err)
	}
	return err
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

// parseRetryAfter reads a Retry-After header given as seconds or as an HTTP date.
func parseRetryAfter(header string) time.Duration {
	if header == "" {
		return retryAfterDefault
	}
	if secs, err := strconv.Atoi(header); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(time.Until(at), 0)
	}
	return retryAfterDefault
}

// drainClose reads a little of an error body so the connection can be reused, then closes it.
func drainClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, errBodyLimit))
	_ = body.Close()
}
