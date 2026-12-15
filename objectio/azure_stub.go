//go:build objectio_no_azure

package objectio

import (
	"context"
	"fmt"
	"net/url"
)

// The build excludes Azure (-tags objectio_no_azure).

func openAzure(context.Context, *url.URL, config) (*Object, error) {
	return nil, fmt.Errorf("%w: azblob:// (built with objectio_no_azure)", ErrProviderNotBuilt)
}

func listAzure(context.Context, string, config) ([]Entry, error) {
	return nil, fmt.Errorf("%w: azblob:// (built with objectio_no_azure)", ErrProviderNotBuilt)
}
