package objectio

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

func TestWithRetry(t *testing.T) {
	t.Parallel()
	reqErr := func(status int, err error) error {
		return &rangeio.RequestError{Op: "open", Status: status, Err: err}
	}

	for name, tc := range map[string]struct {
		failure error
		calls   int // how many times fn runs when it fails every time
	}{
		"transport error is retried":     {errFake, opAttempts},
		"a 500 is retried":               {reqErr(http.StatusInternalServerError, errFake), opAttempts},
		"a 429 is retried":               {reqErr(http.StatusTooManyRequests, errFake), opAttempts},
		"not found is not retried":       {reqErr(http.StatusNotFound, rangeio.ErrNotFound), 1},
		"forbidden is not retried":       {reqErr(http.StatusForbidden, rangeio.ErrPermission), 1},
		"a 400 is not retried":           {reqErr(http.StatusBadRequest, errFake), 1},
		"cancellation is not retried":    {context.Canceled, 1},
		"an insecure URL is not retried": {ErrInsecure, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			_, err := withRetry(t.Context(), func() (int, error) { calls++; return 0, tc.failure })
			require.Error(t, err)
			assert.Equal(t, tc.calls, calls)
		})
	}

	t.Run("stops as soon as it succeeds", func(t *testing.T) {
		t.Parallel()
		calls := 0
		got, err := withRetry(t.Context(), func() (string, error) {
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
		_, err := withRetry(ctx, func() (int, error) { calls++; cancel(); return 0, errFake })
		require.ErrorIs(t, err, errFake)
		assert.Equal(t, 1, calls)
	})
}
