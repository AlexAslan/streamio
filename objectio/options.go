package objectio

import (
	"crypto/tls"
	"errors"
	"fmt"
	"runtime"

	"github.com/AlexAslan/streamio/rangeio"
)

var errNotPositive = errors.New("must be positive")

// Option configures Open.
type Option func(*config) error

type config struct {
	tls           *tls.Config
	reader        []rangeio.Option
	workers       int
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
