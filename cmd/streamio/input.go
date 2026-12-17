package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

var errBadHeaderFlag = errors.New("invalid header")

// remoteFlags are the settings for an --in that names an object; a local --in refuses them.
type remoteFlags struct {
	// opened is the object once the run has opened it, so format detection and the read share one open.
	opened *objectio.Object
	// tls trusts a test server's certificate; the flags never set it.
	tls      *tls.Config
	endpoint string
	region   string
	// headerEnv lists NAME=ENVVAR pairs: a header to send, and the environment variable that holds its value.
	headerEnv     []string
	pathStyle     bool
	allowInsecure bool
	anonymous     bool
}

var (
	errObjectFlagsOnLocalPath = errors.New(
		"these flags apply only when --in is an object URL (s3://, gs://, azblob://, https://)")
	errObjectNotOpened = errors.New("internal error: the object --in was not opened before its format was detected")
)

// setFlags names the object flags that were given, so they can be refused for a local --in instead of being
// silently ignored.
func (f *remoteFlags) setFlags() []string {
	var names []string
	for _, flag := range []struct {
		name string
		set  bool
	}{
		{"--endpoint", f.endpoint != ""},
		{"--region", f.region != ""},
		{"--path-style", f.pathStyle},
		{"--allow-insecure", f.allowInsecure},
		{"--anonymous", f.anonymous},
		{"--header-env", len(f.headerEnv) > 0},
	} {
		if flag.set {
			names = append(names, flag.name)
		}
	}
	return names
}

// registerRemoteFlags adds the flags that apply when --in is an s3://, gs://, azblob:// or https:// URL.
func registerRemoteFlags(cmd *cobra.Command, f *remoteFlags) {
	cmd.Flags().StringVar(&f.endpoint, "endpoint", "",
		"for an object --in: send requests to this S3-compatible service or storage emulator instead of the cloud")
	cmd.Flags().StringVar(&f.region, "region", "", "for an s3:// --in: the region, if not in the environment")
	cmd.Flags().BoolVar(&f.pathStyle, "path-style", false,
		"for an s3:// --in: address the bucket as host/bucket/key, as most S3-compatible services need")
	cmd.Flags().StringArrayVar(&f.headerEnv, "header-env", nil,
		"for an https:// --in: send a header, as NAME=ENVVAR, with the value read from that environment variable "+
			"(repeatable; the value is never on the command line)")
	cmd.Flags().BoolVar(&f.allowInsecure, "allow-insecure", false,
		"for an object --in: allow a plain http:// URL or endpoint (http:// is refused by default)")
	cmd.Flags().BoolVar(&f.anonymous, "anonymous", false,
		"for an s3://, gs:// or azblob:// --in: send no credentials, to read a public bucket")
}

func (f *remoteFlags) options() ([]objectio.Option, error) {
	opts := []objectio.Option{objectio.WithProviders(providers()...)}
	if f.tls != nil {
		opts = append(opts, objectio.WithTLSConfig(f.tls))
	}
	seen := map[string]bool{}
	for _, pair := range f.headerEnv {
		name, envVar, ok := strings.Cut(pair, "=")
		// The pair is not quoted: with no "=", it may be the secret itself.
		if !ok || name == "" || envVar == "" {
			return nil, fmt.Errorf("%w: --header-env wants NAME=ENVVAR", errBadHeaderFlag)
		}
		key := http.CanonicalHeaderKey(name)
		if seen[key] {
			return nil, fmt.Errorf("%w: --header-env names %s twice", errBadHeaderFlag, key)
		}
		seen[key] = true
		value, set := os.LookupEnv(envVar)
		if !set || value == "" {
			return nil, fmt.Errorf("%w: --header-env %s: the environment variable %s is not set or is empty",
				errBadHeaderFlag, name, envVar)
		}
		opts = append(opts, objectio.WithHeader(name, value))
	}
	if f.endpoint != "" {
		opts = append(opts, objectio.WithEndpoint(f.endpoint))
	}
	if f.region != "" {
		opts = append(opts, objectio.WithRegion(f.region))
	}
	if f.pathStyle {
		opts = append(opts, objectio.WithPathStyle())
	}
	if f.allowInsecure {
		opts = append(opts, objectio.WithAllowInsecure())
	}
	if f.anonymous {
		opts = append(opts, objectio.WithAnonymous())
	}
	return opts, nil
}

// isObjectURL reports whether in names an object rather than a local file.
func isObjectURL(in string) bool {
	scheme, _, found := strings.Cut(in, "://")
	if !found {
		return false
	}
	switch strings.ToLower(scheme) {
	case "s3", "gs", "azblob", "https", "http":
		return true
	default:
		return false
	}
}

// displayName is how --in appears in messages: an object URL loses its query and user info, which may hold a
// signature; a local path is shown as given.
func displayName(in string) string {
	if isObjectURL(in) {
		return rangeio.Redact(in)
	}
	return in
}

// openObject opens an object --in. The caller closes it.
func openObject(ctx context.Context, in string, f *remoteFlags) (*objectio.Object, error) {
	opts, err := f.options()
	if err != nil {
		return nil, err
	}
	obj, err := objectio.Open(ctx, in, opts...)
	if errors.Is(err, objectio.ErrUnsupportedScheme) {
		return nil, fmt.Errorf("opening %s: %w (this build reads %s)", displayName(in), err, objectSchemes)
	}
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", displayName(in), err)
	}
	return obj, nil
}

// openInput opens flags' object --in once for the whole run, unless --in is a local file. The caller closes the
// returned func.
func (f *remoteFlags) openInput(ctx context.Context, in string) (func(), error) {
	if !isObjectURL(in) {
		if names := f.setFlags(); len(names) > 0 {
			return nil, fmt.Errorf("%w: %s", errObjectFlagsOnLocalPath, strings.Join(names, ", "))
		}
		return func() {}, nil
	}
	obj, err := openObject(ctx, in, f)
	if err != nil {
		return nil, err
	}
	f.opened = obj
	// Close only cancels fetches and drops idle connections of a read-only object, so its error says nothing
	// the run could act on.
	return func() { _ = obj.Close() }, nil
}

// detectInputFormat sniffs the format of a local file or of the object openInput has already opened.
func detectInputFormat(in string, f *remoteFlags) (streamio.Format, error) {
	if !isObjectURL(in) {
		return detectFileFormat(in)
	}
	if f.opened == nil {
		return "", errObjectNotOpened
	}
	format, err := streamio.DetectFormat(f.opened.Source())
	if err != nil {
		return "", fmt.Errorf("detecting the format of %s: %w", displayName(in), err)
	}
	return format, nil
}
