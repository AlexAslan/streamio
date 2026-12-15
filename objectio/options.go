package objectio

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"runtime"

	"github.com/AlexAslan/streamio/rangeio"
)

var (
	errNotPositive     = errors.New("must be positive")
	errBadEndpoint     = errors.New("objectio: endpoint must be an http(s) URL")
	errEndpointSecrets = errors.New("objectio: endpoint must not contain user info, a query or a fragment")
)

// Option configures Open.
type Option func(*config) error

type config struct {
	tls           *tls.Config
	endpoint      string
	region        string
	reader        []rangeio.Option
	workers       int
	maxKeys       int
	pathStyle     bool
	allowInsecure bool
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

// WithAllowInsecure allows plain http:// URLs and redirects to them, which are refused by default.
func WithAllowInsecure() Option {
	return func(c *config) error {
		c.allowInsecure = true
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
