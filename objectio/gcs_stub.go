//go:build objectio_no_gcs

package objectio

import (
	"context"
	"fmt"
	"net/url"
)

// The build excludes Google Cloud Storage (-tags objectio_no_gcs), which is the largest provider.

func openGCS(context.Context, *url.URL, config) (*Object, error) {
	return nil, fmt.Errorf("%w: gs:// (built with objectio_no_gcs)", ErrProviderNotBuilt)
}

func listGCS(context.Context, string, config) ([]Entry, error) {
	return nil, fmt.Errorf("%w: gs:// (built with objectio_no_gcs)", ErrProviderNotBuilt)
}
