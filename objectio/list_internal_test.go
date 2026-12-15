package objectio

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

var errFake = errors.New("fake failure")

func TestList_Schemes(t *testing.T) {
	t.Parallel()
	_, err := List(t.Context(), "https://example.com/a*")
	require.ErrorIs(t, err, ErrListUnsupported)
	_, err = List(t.Context(), "ftp://x/y")
	require.ErrorIs(t, err, ErrUnsupportedScheme)
	_, err = List(t.Context(), "no-scheme")
	require.ErrorIs(t, err, errInvalidURL)
}
