package objectio_test

import (
	"crypto/tls"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
	"github.com/AlexAslan/streamio/objectio/providers/gcp"
)

const leak = "topsecret"

// TestCloudErrorsNeverLeakSecrets drives each real SDK against a server that fails in several ways, with
// secrets in the credentials, the endpoint and the URL, and checks no secret reaches an error or a name.
func TestCloudErrorsNeverLeakSecrets(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIA"+leak)
	t.Setenv("AWS_SECRET_ACCESS_KEY", leak)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AZURE_STORAGE_KEY", base64.StdEncoding.EncodeToString([]byte(leak)))

	type provider struct {
		scheme string
		path   string
		opts   []objectio.Option
	}
	providers := []provider{
		{scheme: "s3", path: "bucket/dir/key.json", opts: []objectio.Option{objectio.WithPathStyle()}},
		{scheme: "gs", path: "bucket/dir/key.json"},
		{scheme: "azblob", path: "account/container/dir/key.json"},
	}

	for _, status := range []int{http.StatusInternalServerError, http.StatusForbidden, http.StatusNotFound, 0} {
		for _, p := range providers {
			t.Run(p.scheme+"/"+strconv.Itoa(status), func(t *testing.T) {
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "failed", status)
				}))
				endpoint := srv.URL
				if status == 0 { // nothing listening: a transport error that quotes the address
					srv.Close()
				} else {
					defer srv.Close()
				}
				opts := append([]objectio.Option{
					objectio.WithProviders(aws.New(), gcp.New(), azure.New()),
					objectio.WithEndpoint(endpoint),
					objectio.WithTLSConfig(&tls.Config{InsecureSkipVerify: true}),
				}, p.opts...)

				_, err := objectio.Open(t.Context(), p.scheme+"://"+p.path+"?sig="+leak, opts...)
				require.Error(t, err)
				assert.NotContains(t, err.Error(), leak, "Open")

				_, err = objectio.List(t.Context(), p.scheme+"://"+p.path, opts...)
				require.Error(t, err)
				assert.NotContains(t, err.Error(), leak, "List")
			})
		}
	}
}

func TestEndpointWithSecretsIsRejectedWithoutEchoingThem(t *testing.T) {
	for _, endpoint := range []string{
		"https://user:" + leak + "@host/",
		"https://host/?sig=" + leak,
		"https://host/#" + leak,
	} {
		_, err := objectio.Open(t.Context(), "s3://b/k", objectio.WithProviders(aws.New()), objectio.WithEndpoint(endpoint))
		require.Error(t, err)
		assert.NotContains(t, err.Error(), leak)
	}
	_, err := objectio.Open(t.Context(), "s3://b/k",
		objectio.WithProviders(aws.New()), objectio.WithEndpoint("ftp://"+leak))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), leak)
}
