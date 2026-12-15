package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

// remoteFlags are the settings for an --in that names an object; they do nothing for a local path.
type remoteFlags struct {
	// opened is the object once the run has opened it, so format detection and the read share one open.
	opened        *objectio.Object
	endpoint      string
	region        string
	pathStyle     bool
	allowInsecure bool
	anonymous     bool
}

// registerRemoteFlags adds the flags that apply when --in is an s3://, gs://, azblob:// or https:// URL.
func registerRemoteFlags(cmd *cobra.Command, f *remoteFlags) {
	cmd.Flags().StringVar(&f.endpoint, "endpoint", "",
		"for an object --in: send requests to this S3-compatible service or storage emulator instead of the cloud")
	cmd.Flags().StringVar(&f.region, "region", "", "for an s3:// --in: the region, if not in the environment")
	cmd.Flags().BoolVar(&f.pathStyle, "path-style", false,
		"for an s3:// --in: address the bucket as host/bucket/key, as most S3-compatible services need")
	cmd.Flags().BoolVar(&f.allowInsecure, "allow-insecure", false,
		"for an object --in: allow a plain http:// URL or endpoint")
	cmd.Flags().BoolVar(&f.anonymous, "anonymous", false,
		"for an s3://, gs:// or azblob:// --in: send no credentials, to read a public bucket")
}

func (f *remoteFlags) options() []objectio.Option {
	opts := []objectio.Option{objectio.WithProviders(providers()...)}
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
	return opts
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
	obj, err := objectio.Open(ctx, in, f.options()...)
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
		return func() {}, nil
	}
	obj, err := openObject(ctx, in, f)
	if err != nil {
		return nil, err
	}
	f.opened = obj
	return func() { obj.Close() }, nil
}

// detectInputFormat sniffs the format of a local file or an object.
func detectInputFormat(ctx context.Context, in string, f *remoteFlags) (streamio.Format, error) {
	if !isObjectURL(in) {
		return detectFileFormat(in)
	}
	obj := f.opened
	if obj == nil {
		var err error
		if obj, err = openObject(ctx, in, f); err != nil {
			return "", err
		}
		defer obj.Close()
	}
	format, err := streamio.DetectFormat(obj.Source())
	if err != nil {
		return "", fmt.Errorf("detecting the format of %s: %w", displayName(in), err)
	}
	return format, nil
}
