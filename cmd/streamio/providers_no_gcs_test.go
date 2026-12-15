//go:build objectio_no_gcs

package main

import (
	"strings"
	"testing"
)

func TestOpenObject_GCSIsLeftOutOfTheReleaseBuild(t *testing.T) {
	t.Parallel()
	_, err := openObject(t.Context(), "gs://bucket/key.parquet", &remoteFlags{})
	if err == nil || !strings.Contains(err.Error(), "this build reads s3://, azblob:// and https://") {
		t.Fatalf("got %v, want an error naming the schemes this build reads", err)
	}
}
