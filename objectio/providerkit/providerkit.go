package providerkit

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	dialTimeout       = 10 * time.Second
	headerTimeout     = 30 * time.Second
	idleConnTimeout   = 90 * time.Second
	minIdleConns      = 4
	connsPerWorker    = 2
	errBodyLimit      = 4 << 10
	retryAfterDefault = time.Duration(0)
)

// ErrInvalidURL is returned for a URL that cannot name an object. It never quotes the URL, which may hold a signature.
var ErrInvalidURL = errors.New("objectio: invalid URL")

// ErrInsecure is returned for a plain http:// endpoint or redirect when it was not allowed.
var ErrInsecure = errors.New("objectio: refusing a non-https URL")

// NewTransport builds a transport with TLS verification on, timeouts set, content decoding off (it would
// break byte ranges) and enough idle connections that every worker can keep one.
func NewTransport(cfg *tls.Config, workers int) *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: dialTimeout}).DialContext,
		TLSClientConfig:       cfg,
		TLSHandshakeTimeout:   dialTimeout,
		ResponseHeaderTimeout: headerTimeout,
		IdleConnTimeout:       idleConnTimeout,
		MaxIdleConnsPerHost:   max(minIdleConns, connsPerWorker*workers),
		DisableCompression:    true,
		ForceAttemptHTTP2:     true,
	}
}

// CleanErr removes the request URL, which may hold a signature, from an error from net/http.
func CleanErr(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s: %w", strings.ToLower(urlErr.Op), urlErr.Err)
	}
	return err
}

// ParseRetryAfter reads a Retry-After header given as seconds or as an HTTP date.
func ParseRetryAfter(header string) time.Duration {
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

// DrainClose reads a little of an error body so the connection can be reused, then closes it.
func DrainClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, errBodyLimit))
	_ = body.Close()
}

// InsecureEndpoint reports whether endpoint is plain http:// and so needs allowInsecure.
func InsecureEndpoint(endpoint string) bool {
	return strings.HasPrefix(strings.ToLower(endpoint), "http://")
}
