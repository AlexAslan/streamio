package rangeio_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/AlexAslan/streamio/rangeio"
)

func TestRedact(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{"plain object url", "s3://bucket/dir/key.parquet", "s3://bucket/dir/key.parquet"},
		{
			"presigned query dropped",
			"https://b.s3.amazonaws.com/k.parquet?X-Amz-Signature=abc&X-Amz-Credential=id",
			"https://b.s3.amazonaws.com/k.parquet",
		},
		{
			"sas token dropped",
			"https://acct.blob.core.windows.net/c/b?sv=2024&sig=secret",
			"https://acct.blob.core.windows.net/c/b",
		},
		{"user info dropped", "https://user:pass@host.example/path", "https://host.example/path"},
		{"fragment dropped", "https://host.example/p#token=x", "https://host.example/p"},
		{"unparseable is not echoed", "ht tp://bad host/?sig=secret", "invalid-url"},
		{"no scheme is not echoed", "bucket/key?sig=secret", "invalid-url"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := rangeio.Redact(tt.in)
			assert.Equal(t, tt.want, got)
			assert.NotContains(t, got, "secret")
		})
	}
}
