package objectio

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"strings"

	"github.com/AlexAslan/streamio/rangeio"
)

var (
	errNotPositive       = errors.New("must be positive")
	errBadEndpoint       = errors.New("objectio: endpoint must be an http(s) URL")
	errDuplicateProvider = errors.New("objectio: two providers for the scheme")
	errBadProvider       = errors.New("objectio: a provider needs a scheme other than http and https")
	errEndpointSecrets   = errors.New("objectio: endpoint must not contain user info, a query or a fragment")
)

// Option configures Open.
type Option func(*config) error

type config struct {
	tls           *tls.Config
	providers     map[string]Provider
	headers       http.Header
	endpoint      string
	region        string
	reader        []rangeio.Option
	workers       int
	maxKeys       int
	pathStyle     bool
	allowInsecure bool
	anonymous     bool
}

// Settings is what Open and List hand to a Provider: the options that apply to every store.
type Settings struct {
	// TLS is the TLS configuration for https connections; nil uses the system roots.
	TLS *tls.Config
	// Endpoint, if set, replaces the provider's service address, for S3-compatible services and emulators.
	Endpoint string
	// Region is the S3 region, empty to take it from the environment.
	Region string
	// Workers is how many goroutines will read at once, which sizes the connection pool.
	Workers int
	// MaxKeys caps how many matching objects a listing holds; zero means the default.
	MaxKeys int
	// PathStyle addresses buckets as host/bucket/key.
	PathStyle bool
	// AllowInsecure allows an http:// endpoint.
	AllowInsecure bool
	// Anonymous reads without credentials, for public buckets.
	Anonymous bool
}

func (c config) settings() Settings {
	return Settings{
		TLS: c.tls, Endpoint: c.endpoint, Region: c.region, Workers: c.workers, MaxKeys: c.maxKeys,
		PathStyle: c.pathStyle, AllowInsecure: c.allowInsecure, Anonymous: c.anonymous,
	}
}

func newConfig(opts []Option) (config, error) {
	cfg := config{workers: runtime.GOMAXPROCS(0)}
	for _, opt := range opts {
		if err := opt(&cfg); err != nil {
			return config{}, err
		}
	}
	return cfg, nil
}

// WithProviders makes the given providers available to Open and List, each for its own URL scheme. The
// https scheme is built in; every other scheme needs a provider from objectio/providers.
func WithProviders(providers ...Provider) Option {
	return func(c *config) error {
		for _, p := range providers {
			scheme := ""
			if p != nil {
				scheme = strings.ToLower(p.Scheme())
			}
			if scheme == "" || scheme == schemeHTTP || scheme == schemeHTTPS {
				return errBadProvider
			}
			if _, dup := c.providers[scheme]; dup {
				return fmt.Errorf("%w %q", errDuplicateProvider, scheme)
			}
			if c.providers == nil {
				c.providers = map[string]Provider{}
			}
			c.providers[scheme] = p
		}
		return nil
	}
}

// WithWorkers sets how many goroutines will read at once, which sizes the connection pool and the cache.
func WithWorkers(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return fmt.Errorf("objectio: workers %w", errNotPositive)
		}
		c.workers = n
		return nil
	}
}

// WithHeader sends a header, such as an API key or a bearer token, with every request to an https:// object. It is
// dropped when a redirect leaves the origin, and opening an http:// object with a header is refused.
func WithHeader(name, value string) Option {
	return func(c *config) error {
		if err := validHeader(name, value); err != nil {
			return err
		}
		if c.headers == nil {
			c.headers = http.Header{}
		}
		c.headers.Set(name, value)
		return nil
	}
}

// CheckHeader reports whether WithHeader would accept the name and value, so a configuration can be refused before
// any object is opened. The error never quotes the value.
func CheckHeader(name, value string) error { return validHeader(name, value) }

// ErrBadHeader is returned for a header name or value that cannot be sent; the header's value is never quoted.
var ErrBadHeader = errors.New("objectio: invalid header")

// reservedHeader reports whether canonical names a header objectio sets itself, because the reader depends on it.
func reservedHeader(canonical string) bool {
	switch canonical {
	case "Range", "If-Match", "Host", "Content-Length", "Content-Encoding", "Accept-Encoding",
		"Transfer-Encoding", "Connection", "User-Agent":
		return true
	default:
		return false
	}
}

func validHeader(name, value string) error {
	if name == "" || strings.ContainsFunc(name, func(r rune) bool { return !isTokenChar(r) }) {
		return fmt.Errorf("%w: the name is not a valid token", ErrBadHeader)
	}
	if reservedHeader(http.CanonicalHeaderKey(name)) {
		return fmt.Errorf("%w: %s is set by objectio", ErrBadHeader, http.CanonicalHeaderKey(name))
	}
	if strings.ContainsFunc(value, func(r rune) bool { return r < ' ' && r != '\t' || r == 0x7f }) {
		return fmt.Errorf("%w: %s has a control character in its value", ErrBadHeader, http.CanonicalHeaderKey(name))
	}
	return nil
}

// isTokenChar reports whether r may appear in an HTTP header name (RFC 9110 token).
func isTokenChar(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	default:
		return strings.ContainsRune("!#$%&'*+-.^_`|~", r)
	}
}

// WithAllowInsecure allows plain http:// URLs and redirects to them, which are refused by default.
func WithAllowInsecure() Option {
	return func(c *config) error {
		c.allowInsecure = true
		return nil
	}
}

// WithAnonymous reads without credentials, so a public bucket works with none configured. It applies to
// s3://, gs:// and azblob:// objects and has no effect on https://.
func WithAnonymous() Option {
	return func(c *config) error {
		c.anonymous = true
		return nil
	}
}

// WithTLSConfig sets the TLS settings for https connections, for example to trust a private certificate authority.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *config) error {
		c.tls = cfg.Clone()
		return nil
	}
}

// WithReaderOptions passes options through to the rangeio.ReaderAt, such as its block size.
func WithReaderOptions(opts ...rangeio.Option) Option {
	return func(c *config) error {
		c.reader = append(c.reader, opts...)
		return nil
	}
}

// WithEndpoint sends S3 requests to an S3-compatible service such as MinIO or an emulator instead of AWS.
func WithEndpoint(endpoint string) Option {
	return func(c *config) error {
		u, err := url.Parse(endpoint)
		if err != nil || u.Host == "" || (u.Scheme != schemeHTTPS && u.Scheme != schemeHTTP) {
			return errBadEndpoint
		}
		// An endpoint with a password or a signature would be echoed back by the SDKs in their errors.
		if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errEndpointSecrets
		}
		c.endpoint = endpoint
		return nil
	}
}

// WithPathStyle addresses buckets as host/bucket/key, which most S3-compatible services need.
func WithPathStyle() Option {
	return func(c *config) error {
		c.pathStyle = true
		return nil
	}
}

// WithRegion sets the S3 region, overriding the one from the environment or shared config.
func WithRegion(region string) Option {
	return func(c *config) error {
		c.region = region
		return nil
	}
}

// WithMaxKeys caps how many matching objects List holds in memory; the default is 100,000.
func WithMaxKeys(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return fmt.Errorf("objectio: max keys %w", errNotPositive)
		}
		c.maxKeys = n
		return nil
	}
}
