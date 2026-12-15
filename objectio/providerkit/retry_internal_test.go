package providerkit

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

var errFake = errors.New("fake failure")

func TestWithRetry(t *testing.T) {
	t.Parallel()
	reqErr := func(status int, err error) error {
		return &rangeio.RequestError{Op: "open", Status: status, Err: err}
	}

	for name, tc := range map[string]struct {
		failure error
		calls   int // how many times fn runs when it fails every time
	}{
		"transport error is retried":              {errFake, OpAttempts},
		"a 500 is retried":                        {reqErr(http.StatusInternalServerError, errFake), OpAttempts},
		"a 429 is retried":                        {reqErr(http.StatusTooManyRequests, errFake), OpAttempts},
		"not found is not retried":                {reqErr(http.StatusNotFound, rangeio.ErrNotFound), 1},
		"forbidden is not retried":                {reqErr(http.StatusForbidden, rangeio.ErrPermission), 1},
		"a 400 is not retried":                    {reqErr(http.StatusBadRequest, errFake), 1},
		"cancellation is not retried":             {context.Canceled, 1},
		"an insecure URL is not retried":          {ErrInsecure, 1},
		"an untrusted certificate is not retried": {x509.UnknownAuthorityError{}, 1},
		"a wrong host name is not retried":        {x509.HostnameError{Host: "h"}, 1},
		"an unknown host is not retried":          {&net.DNSError{Err: "no such host", IsNotFound: true}, 1},
		"a failed DNS lookup is retried":          {&net.DNSError{Err: "timeout", IsTimeout: true}, OpAttempts},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			_, err := WithRetry(t.Context(), func() (int, error) { calls++; return 0, tc.failure })
			require.Error(t, err)
			assert.Equal(t, tc.calls, calls)
		})
	}

	t.Run("stops as soon as it succeeds", func(t *testing.T) {
		t.Parallel()
		calls := 0
		got, err := WithRetry(t.Context(), func() (string, error) {
			calls++
			if calls < 2 {
				return "", errFake
			}
			return "ok", nil
		})
		require.NoError(t, err)
		assert.Equal(t, "ok", got)
		assert.Equal(t, 2, calls)
	})

	t.Run("stops waiting when the context ends", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		_, err := WithRetry(ctx, func() (int, error) { calls++; cancel(); return 0, errFake })
		require.ErrorIs(t, err, errFake)
		assert.Equal(t, 1, calls)
	})
}
