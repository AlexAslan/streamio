//go:build objectio_no_gcs

package objectio_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
)

const gcsBuilt = false

func TestGCSIsLeftOutOfTheBuild(t *testing.T) {
	_, err := objectio.Open(t.Context(), "gs://bucket/key")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
	_, err = objectio.List(t.Context(), "gs://bucket/*")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
}
