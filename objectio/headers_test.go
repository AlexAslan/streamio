package objectio_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
)

const headerSecret = "s3cr3t-token"

func TestWithHeader_SentOnTheProbeAndEveryRead(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(10_000), true)
	o := mustOpen(t, s,
		objectio.WithHeader("X-Api-Key", headerSecret),
		objectio.WithHeader("authorization", "Bearer "+headerSecret))
	_, err := o.ReadAt(make([]byte, 100), 5000)
	require.NoError(t, err)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.GreaterOrEqual(t, len(s.headers), 2)
	for i, h := range s.headers {
		assert.Equal(t, headerSecret, h.Get("X-Api-Key"), "request %d", i)
		assert.Equal(t, "Bearer "+headerSecret, h.Get("Authorization"), "request %d", i)
	}
}

func TestWithHeader_NotSentToAnotherHostAfterARedirect(t *testing.T) {
	t.Parallel()

	origin := newServer(t, testData(2000), true)
	target := newServer(t, testData(2000), true)
	origin.Config.Handler = http.RedirectHandler(target.url("/real", ""), http.StatusFound)

	o, err := openTLS(t, origin, "/f", "", objectio.WithHeader("X-Api-Key", headerSecret))
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Close() })
	_, err = o.ReadAt(make([]byte, 10), 0)
	require.NoError(t, err)

	target.mu.Lock()
	defer target.mu.Unlock()
	require.NotEmpty(t, target.headers, "the redirect was followed")
	for i, h := range target.headers {
		assert.Empty(t, h.Get("X-Api-Key"), "the credential followed the redirect on request %d", i)
	}
}

func TestWithHeader_Rejects(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct{ name, value string }{
		"empty name":               {"", "v"},
		"space in the name":        {"X Api", "v"},
		"colon in the name":        {"X-Api:", "v"},
		"newline in the value":     {"X-Api-Key", "a\r\nX-Evil: 1"},
		"control byte in value":    {"X-Api-Key", "a\x00b"},
		"range is objectio's":      {"Range", "bytes=0-1"},
		"if-match is objectio's":   {"if-match", `"x"`},
		"host":                     {"Host", "evil"},
		"accept-encoding":          {"Accept-Encoding", "gzip"},
		"content-encoding":         {"Content-Encoding", "gzip"},
		"user-agent is objectio's": {"User-Agent", "x"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := objectio.CheckHeader(tc.name, tc.value)
			require.ErrorIs(t, err, objectio.ErrBadHeader)
			if len(tc.value) > 3 {
				assert.NotContains(t, err.Error(), tc.value, "the value is never quoted")
			}

			// WithHeader refuses it too, before any request: the host does not resolve, so a request would
			// fail with a different error.
			_, err = objectio.Open(t.Context(), "https://objectio-test.invalid/f", objectio.WithHeader(tc.name, tc.value))
			require.ErrorIs(t, err, objectio.ErrBadHeader)
		})
	}
}

func TestWithHeader_RefusedOverPlainHTTP(t *testing.T) {
	t.Parallel()

	s := newServer(t, testData(100), false)
	_, err := objectio.Open(t.Context(), s.url("/f", ""), objectio.WithAllowInsecure(),
		objectio.WithHeader("X-Api-Key", headerSecret))
	require.ErrorIs(t, err, objectio.ErrInsecure)
	assert.NotContains(t, err.Error(), headerSecret)
	assert.Zero(t, s.requests.Load(), "nothing is sent")

	// Without a header the same object opens.
	o, err := objectio.Open(t.Context(), s.url("/f", ""), objectio.WithAllowInsecure())
	require.NoError(t, err)
	require.NoError(t, o.Close())
}

func TestCheckHeader(t *testing.T) {
	t.Parallel()
	require.NoError(t, objectio.CheckHeader("X-Api-Key", headerSecret))
	require.ErrorIs(t, objectio.CheckHeader("Range", "bytes=0-1"), objectio.ErrBadHeader)
	require.ErrorIs(t, objectio.CheckHeader("X-Api-Key", "a\nb"), objectio.ErrBadHeader)
}
