//go:build objectio_no_s3

package objectio

import (
	"context"
	"fmt"
	"net/url"
)

// The build excludes S3 (-tags objectio_no_s3).

func openS3(context.Context, *url.URL, config) (*Object, error) {
	return nil, fmt.Errorf("%w: s3:// (built with objectio_no_s3)", ErrProviderNotBuilt)
}

func listS3(context.Context, string, config) ([]Entry, error) {
	return nil, fmt.Errorf("%w: s3:// (built with objectio_no_s3)", ErrProviderNotBuilt)
}
