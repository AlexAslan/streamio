package objectio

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

// lister streams every object whose key starts with prefix, in any order, stopping when yield returns false.
// Provider adapters implement it, paginating internally.
type lister func(ctx context.Context, prefix string, yield func(Entry) bool) error

// literalPrefix returns the part of a key pattern before its first wildcard, which is all a provider can filter on.
func literalPrefix(pattern string) string {
	if i := strings.IndexAny(pattern, `*?[\`); i >= 0 {
		return pattern[:i]
	}
	return pattern
}

// matchEntries lists with the pattern's literal prefix, skips "dir/" marker keys and keeps those matching the
// whole pattern; `*` stays within one path segment.
func matchEntries(ctx context.Context, list lister, pattern string, maxKeys int) ([]Entry, error) {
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
	switch strings.ToLower(scheme) {
	case "s3":
		bucket, keyPattern, _ := strings.Cut(rest, "/")
		if bucket == "" {
			return nil, errInvalidURL
		}
		client, closeIdle, clientErr := newS3Client(ctx, cfg)
		if clientErr != nil {
			return nil, clientErr
		}
		defer closeIdle()
		return withURLs(matchEntries(ctx, s3Lister(client, bucket), keyPattern, cfg.maxKeys))(
			"s3://" + bucket + "/")
	case schemeHTTPS, schemeHTTP:
		return nil, fmt.Errorf("%w %q", ErrListUnsupported, scheme)
	case "gs":
		bucket, keyPattern, _ := strings.Cut(rest, "/")
		if bucket == "" {
			return nil, errInvalidURL
		}
		client, closeClient, clientErr := newGCSClient(ctx, cfg)
		if clientErr != nil {
			return nil, clientErr
		}
		defer closeClient()
		return withURLs(matchEntries(ctx, sdkBucket{client.Bucket(bucket)}.list, keyPattern, cfg.maxKeys))(
			"gs://" + bucket + "/")
	case "azblob":
		ref, ok := splitAzure(rest)
		if !ok {
			return nil, errInvalidURL
		}
		client, closeIdle, clientErr := newAzureClient(ref.account, cfg)
		if clientErr != nil {
			return nil, clientErr
		}
		defer closeIdle()
		return withURLs(matchEntries(ctx, sdkContainer{client, ref.container}.list, ref.key, cfg.maxKeys))(
			"azblob://" + ref.account + "/" + ref.container + "/")
	default:
		return nil, fmt.Errorf("%w %q", ErrUnsupportedScheme, scheme)
	}
}

// withURLs fills each entry's URL from base, passing a listing error through.
func withURLs(entries []Entry, err error) func(base string) ([]Entry, error) {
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
