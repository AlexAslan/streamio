package objectio

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/AlexAslan/streamio/objectio/providerkit"
)

// ErrTooManyKeys is returned when a listing matches more objects than the configured cap.
var ErrTooManyKeys = providerkit.ErrTooManyKeys

// Entry is one listed object: its key within the bucket, the URL that opens it, size, version (ETag or
// generation) and modified time.
type Entry = providerkit.Entry

// ErrListUnsupported is returned by List for a scheme that has no listing, such as https.
var ErrListUnsupported = errors.New("objectio: listing is not supported for this scheme")

// List returns the objects matching a pattern such as s3://bucket/logs/2026/*.parquet, where `*` stays within
// one path segment. Names are keys within the bucket.
func List(ctx context.Context, pattern string, opts ...Option) ([]Entry, error) {
	cfg, err := newConfig(opts)
	if err != nil {
		return nil, err
	}
	scheme, rest, found := strings.Cut(pattern, "://")
	if !found {
		return nil, errInvalidURL
	}
	lower := strings.ToLower(scheme)
	if lower == schemeHTTPS || lower == schemeHTTP {
		return nil, fmt.Errorf("%w %q", ErrListUnsupported, scheme)
	}
	p, ok := cfg.providers[lower]
	if !ok {
		return nil, fmt.Errorf("%w %q", ErrUnsupportedScheme, scheme)
	}
	return p.List(ctx, rest, cfg.settings())
}
