package rangeio_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

var (
	errBoom  = errors.New("boom")
	errReset = errors.New("reset")
)

func TestRequestError(t *testing.T) {
	t.Parallel()

	t.Run("unwraps to the sentinel", func(t *testing.T) {
		t.Parallel()

		err := error(&rangeio.RequestError{
			Op: "read", Name: "s3://b/k", Off: 8, Len: 16, Status: 404, Err: rangeio.ErrNotFound,
		})
		require.ErrorIs(t, err, rangeio.ErrNotFound)
		require.NotErrorIs(t, err, rangeio.ErrPermission)
	})

	t.Run("message names the range and status but no query", func(t *testing.T) {
		t.Parallel()

		err := &rangeio.RequestError{
			Op: "read", Name: "https://host/p", Off: 8, Len: 16, Status: 503, Err: errBoom,
		}
		assert.Equal(t, "rangeio: read https://host/p [8+16]: status 503: boom", err.Error())
	})

	t.Run("no status is left out", func(t *testing.T) {
		t.Parallel()

		err := &rangeio.RequestError{Op: "read", Name: "https://host/p", Off: 0, Len: 4, Err: errReset}
		assert.Equal(t, "rangeio: read https://host/p [0+4]: reset", err.Error())
	})
}
