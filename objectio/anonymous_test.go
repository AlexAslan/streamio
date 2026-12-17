package objectio_test

import (
	"crypto/tls"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/objectio/providers/aws"
	"github.com/AlexAslan/streamio/objectio/providers/azure"
)

// TestAnonymous_SendsNoCredentials checks, against a server that refuses every request, that the S3 and Azure
// providers sign requests when credentials are configured and send none under WithAnonymous.
func TestAnonymous_SendsNoCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AZURE_STORAGE_KEY", base64.StdEncoding.EncodeToString([]byte("key")))

	for _, tc := range []struct {
		provider     objectio.Provider
		scheme, path string
		opts         []objectio.Option
	}{
		{aws.New(), "s3", "bucket/key.json", []objectio.Option{objectio.WithPathStyle()}},
		{azure.New(), "azblob", "account/container/key.json", nil},
	} {
		for _, anonymous := range []bool{false, true} {
			t.Run(tc.scheme, func(t *testing.T) {
				var (
					mu   sync.Mutex
					seen []string
				)
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					seen = append(seen, r.Header.Get("Authorization"))
					mu.Unlock()
					http.Error(w, "refused", http.StatusForbidden)
				}))
				defer srv.Close()

				opts := append([]objectio.Option{
					objectio.WithProviders(tc.provider), objectio.WithEndpoint(srv.URL),
					objectio.WithTLSConfig(&tls.Config{InsecureSkipVerify: true}),
				}, tc.opts...)
				if anonymous {
					opts = append(opts, objectio.WithAnonymous())
				}
				_, err := objectio.Open(t.Context(), tc.scheme+"://"+tc.path, opts...)
				require.Error(t, err)

				mu.Lock()
				defer mu.Unlock()
				require.NotEmpty(t, seen)
				for _, got := range seen {
					if anonymous {
						assert.Empty(t, got, "anonymous requests carry no credentials")
					} else {
						assert.NotEmpty(t, got, "configured credentials sign the request")
					}
				}
			})
		}
	}
}
