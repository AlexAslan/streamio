package rangeio

import (
	"errors"
	"fmt"
	"runtime"
	"time"
)

const (
	// DefaultBlockSize is the block size used when WithBlockSize is not given.
	DefaultBlockSize = 4 << 20
	// DefaultStallTimeout is how long a request may go without receiving a byte.
	DefaultStallTimeout = 30 * time.Second
	// DefaultMaxRetries is how many times one block fetch is retried.
	DefaultMaxRetries = 3
	// DefaultReadAhead is how many blocks are prefetched after a sequential read.
	DefaultReadAhead = 2
	// DefaultRetryBudget is how many retries one ReaderAt may spend in total.
	DefaultRetryBudget = 100

	minCacheBlocks = 8
	// cacheBytesPerWorker is how much cache each worker gets by default. Measured on a 1.5 GB Parquet
	// file, a cache below about 32 MiB per worker thrashes (up to 50 times the file is fetched), and
	// above it every block is fetched once; see docs/remote.md.
	cacheBytesPerWorker = 32 << 20
)

// errNotPositive is wrapped by every option that needs a value above zero.
var errNotPositive = errors.New("must be positive")

// Option configures a ReaderAt; New reports an invalid one as an error.
type Option func(*config) error

type config struct {
	blockSize    int
	cacheBlocks  int
	workers      int
	readAhead    int
	maxRetries   int
	retryBudget  int
	memoryLimit  int64
	stallTimeout time.Duration
}

func defaultConfig() config {
	return config{
		blockSize:    DefaultBlockSize,
		workers:      runtime.GOMAXPROCS(0),
		readAhead:    DefaultReadAhead,
		maxRetries:   DefaultMaxRetries,
		retryBudget:  DefaultRetryBudget,
		stallTimeout: DefaultStallTimeout,
	}
}

// maxBlocks returns how many blocks the cache may hold before it evicts: the explicit setting, or
// cacheBytesPerWorker per worker divided by the block size, never fewer than minCacheBlocks.
func (c config) maxBlocks() int {
	if c.cacheBlocks > 0 {
		return c.cacheBlocks
	}
	return max(minCacheBlocks, int(int64(c.workers)*cacheBytesPerWorker/int64(c.blockSize)))
}

// WithBlockSize sets the size in bytes of the blocks fetched from the object.
func WithBlockSize(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return fmt.Errorf("rangeio: block size %w", errNotPositive)
		}
		c.blockSize = n
		return nil
	}
}

// WithCacheBlocks sets how many blocks the cache holds, overriding the default of 32 MiB per worker.
func WithCacheBlocks(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return fmt.Errorf("rangeio: cache blocks %w", errNotPositive)
		}
		c.cacheBlocks = n
		return nil
	}
}

// WithWorkers sets how many goroutines are expected to read at once, which sizes the cache.
func WithWorkers(n int) Option {
	return func(c *config) error {
		if n <= 0 {
			return fmt.Errorf("rangeio: workers %w", errNotPositive)
		}
		c.workers = n
		return nil
	}
}

// WithMemoryLimit caps the bytes the cache may hold, whatever the block count says.
func WithMemoryLimit(bytes int64) Option {
	return func(c *config) error {
		if bytes <= 0 {
			return fmt.Errorf("rangeio: memory limit %w", errNotPositive)
		}
		c.memoryLimit = bytes
		return nil
	}
}

// WithReadAhead sets how many blocks are prefetched after a sequential read; zero turns it off.
func WithReadAhead(blocks int) Option {
	return func(c *config) error {
		if blocks < 0 {
			return fmt.Errorf("rangeio: read-ahead %w", errNotNegative)
		}
		c.readAhead = blocks
		return nil
	}
}

// WithStallTimeout sets how long a request may receive no bytes before it is abandoned and retried.
func WithStallTimeout(d time.Duration) Option {
	return func(c *config) error {
		if d <= 0 {
			return fmt.Errorf("rangeio: stall timeout %w", errNotPositive)
		}
		c.stallTimeout = d
		return nil
	}
}

// WithMaxRetries sets how many times a failed block fetch is retried; zero turns retries off.
func WithMaxRetries(n int) Option {
	return func(c *config) error {
		if n < 0 {
			return fmt.Errorf("rangeio: max retries %w", errNotNegative)
		}
		c.maxRetries = n
		return nil
	}
}

// WithRetryBudget caps the retries a ReaderAt may spend over its whole life, so a failing store is
// given up on instead of retried for every block; zero turns retries off.
func WithRetryBudget(n int) Option {
	return func(c *config) error {
		if n < 0 {
			return fmt.Errorf("rangeio: retry budget %w", errNotNegative)
		}
		c.retryBudget = n
		return nil
	}
}

// errNotNegative is wrapped by every option that accepts zero but not less.
var errNotNegative = errors.New("must not be negative")
