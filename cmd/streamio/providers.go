//go:build !objectio_no_gcs

package main

import (
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
	"github.com/AlexAslan/streamio/objectio/providers/gcp"
)

// objectSchemes names the object URLs this build can read.
const objectSchemes = "s3://, gs://, azblob:// and https://"

// providers returns the object stores this build can read from.
func providers() []objectio.Provider {
	return []objectio.Provider{aws.New(), azure.New(), gcp.New()}
}
