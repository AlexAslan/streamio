//go:build objectio_no_s3

package objectio_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
)

const s3Built = false

func TestS3IsLeftOutOfTheBuild(t *testing.T) {
	_, err := objectio.Open(t.Context(), "s3://bucket/key")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
	_, err = objectio.List(t.Context(), "s3://bucket/*")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
}
