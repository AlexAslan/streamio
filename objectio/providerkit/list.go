package providerkit

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// ErrTooManyKeys is returned when a listing matches more objects than the configured cap.
var ErrTooManyKeys = errors.New("objectio: listing matched too many objects")

// defaultMaxKeys bounds the entries List holds in memory.
const defaultMaxKeys = 100_000

// Entry is one listed object: its key within the bucket, the URL that opens it, size, version (ETag or
// generation) and modified time.
type Entry struct {
	ModTime time.Time
	Name    string
	URL     string
	Version string
	Size    int64
}

// Lister streams every object whose key starts with prefix, in any order, stopping when yield returns false.
// Provider adapters implement it, paginating internally.
type Lister func(ctx context.Context, prefix string, yield func(Entry) bool) error

// literalPrefix returns the part of a key pattern before its first wildcard, which is all a provider can filter on.
func literalPrefix(pattern string) string {
	if i := strings.IndexAny(pattern, `*?[\`); i >= 0 {
		return pattern[:i]
	}
	return pattern
}

// MatchEntries lists with the pattern's literal prefix, skips "dir/" marker keys and keeps those matching the
// whole pattern; `*` stays within one path segment.
func MatchEntries(ctx context.Context, list Lister, pattern string, maxKeys int) ([]Entry, error) {
	if _, err := path.Match(pattern, ""); err != nil {
		return nil, fmt.Errorf("objectio: invalid pattern: %w", err)
	}
	if maxKeys <= 0 {
		maxKeys = defaultMaxKeys
	}

	var (
		out      []Entry
		overflow bool
	)
	err := list(ctx, literalPrefix(pattern), func(e Entry) bool {
		if strings.HasSuffix(e.Name, "/") {
			return true
		}
		if ok, _ := path.Match(pattern, e.Name); !ok {
			return true
		}
		if len(out) >= maxKeys {
			overflow = true
			return false
		}
		out = append(out, e)
		return true
	})
	if err != nil {
		return nil, err
	}
	if overflow {
		return nil, fmt.Errorf("%w (cap %d)", ErrTooManyKeys, maxKeys)
	}
	return out, nil
}

// WithURLs fills each entry's URL from base, passing a listing error through.
func WithURLs(entries []Entry, err error) func(base string) ([]Entry, error) {
	return func(base string) ([]Entry, error) {
		if err != nil {
			return nil, err
		}
		for i := range entries {
			entries[i].URL = base + entries[i].Name
		}
		return entries, nil
	}
}
