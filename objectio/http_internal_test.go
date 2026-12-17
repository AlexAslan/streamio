package objectio

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSameOrigin(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		a, b string
		want bool
	}{
		"identical":        {"https://h.example/a", "https://h.example/b?q=1", true},
		"host case":        {"https://H.example/a", "https://h.EXAMPLE/a", true},
		"other host":       {"https://h.example/a", "https://other.example/a", false},
		"other port":       {"https://h.example/a", "https://h.example:8443/a", false},
		"downgrade":        {"https://h.example/a", "http://h.example/a", false},
		"explicit vs bare": {"https://h.example:443/a", "https://h.example/a", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, err := url.Parse(tc.a)
			require.NoError(t, err)
			b, err := url.Parse(tc.b)
			require.NoError(t, err)
			assert.Equal(t, tc.want, sameOrigin(a, b))
		})
	}
}
