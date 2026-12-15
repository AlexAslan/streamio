//go:build objectio_no_azure

package objectio_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
)

const azureBuilt = false

func TestAzureIsLeftOutOfTheBuild(t *testing.T) {
	_, err := objectio.Open(t.Context(), "azblob://bucket/key")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
	_, err = objectio.List(t.Context(), "azblob://bucket/*")
	require.ErrorIs(t, err, objectio.ErrProviderNotBuilt)
}
