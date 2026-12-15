package objectio

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errBoom = errors.New("boom")

func fakeLister(keys ...string) (lister, *string) {
	var gotPrefix string
	return func(_ context.Context, prefix string, yield func(Entry) bool) error {
		gotPrefix = prefix
		for _, k := range keys {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			if !yield(Entry{Name: k, Size: int64(len(k))}) {
				return nil
			}
		}
		return nil
	}, &gotPrefix
}

func TestLiteralPrefix(t *testing.T) {
	t.Parallel()
	for pattern, want := range map[string]string{
		"logs/2026/*.parquet": "logs/2026/",
		"logs/a?c":            "logs/a",
		"logs/[ab]/x":         "logs/",
		"logs/plain.json":     "logs/plain.json",
		`logs/a\*b`:           "logs/a",
		"*":                   "",
	} {
		assert.Equal(t, want, literalPrefix(pattern), pattern)
	}
}

func TestMatchEntries(t *testing.T) {
	t.Parallel()
	keys := []string{
		"logs/", "logs/a.parquet", "logs/b.json", "logs/sub/", "logs/sub/c.parquet", "other/d.parquet",
	}
	tests := []struct {
		name, pattern, prefix string
		want                  []string
	}{
		{"star stays in segment", "logs/*.parquet", "logs/", []string{"logs/a.parquet"}},
		{"nested segment", "logs/*/*.parquet", "logs/", []string{"logs/sub/c.parquet"}},
		{"exact key", "logs/b.json", "logs/b.json", []string{"logs/b.json"}},
		{"markers skipped", "logs/*", "logs/", []string{"logs/a.parquet", "logs/b.json"}},
		{"no match", "logs/*.csv", "logs/", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l, prefix := fakeLister(keys...)
			got, err := matchEntries(t.Context(), l, tt.pattern, 0)
			require.NoError(t, err)
			assert.Equal(t, tt.prefix, *prefix)
			var names []string
			for _, e := range got {
				names = append(names, e.Name)
			}
			assert.Equal(t, tt.want, names)
		})
	}
}

func TestMatchEntries_Errors(t *testing.T) {
	t.Parallel()
	l, _ := fakeLister("a/1", "a/2", "a/3")

	_, err := matchEntries(t.Context(), l, "a/[", 0)
	require.Error(t, err)

	_, err = matchEntries(t.Context(), l, "a/*", 2)
	require.ErrorIs(t, err, ErrTooManyKeys)

	boom := errBoom
	_, err = matchEntries(t.Context(), func(context.Context, string, func(Entry) bool) error { return boom }, "a/*", 0)
	require.ErrorIs(t, err, boom)
}
