package objectio

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/rangeio"
)

var (
	// ErrUnsupportedScheme is returned for a URL scheme Open cannot read.
	ErrUnsupportedScheme = errors.New("objectio: unsupported URL scheme")
	// ErrProviderNotBuilt is returned for a scheme whose provider was left out of the build with a build tag.
	ErrProviderNotBuilt = errors.New("objectio: this provider was left out of the build")
	// ErrInsecure is returned for an http:// URL, or a redirect to one, unless WithAllowInsecure is set.
	ErrInsecure = errors.New("objectio: refusing a non-https URL")

	errInvalidURL = errors.New("objectio: invalid URL")
)

// Object is an opened remote object: a rangeio.ReaderAt that also knows its display name.
type Object struct {
	*rangeio.ReaderAt

	closeIdle func()
	info      rangeio.Info
}

// Open reads the size and version of the object at rawURL and returns it as a ReaderAt; ctx bounds every
// later read until Close. A URL is never included in an error or a name, because it may carry a signature.
func Open(ctx context.Context, rawURL string, opts ...Option) (*Object, error) {
	cfg, err := newConfig(opts)
	if err != nil {
		return nil, err
	}

	// url.Parse errors quote the whole URL, so they are replaced rather than wrapped.
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return nil, errInvalidURL
	}

	switch strings.ToLower(u.Scheme) {
	case schemeHTTPS, schemeHTTP:
		return openHTTP(ctx, u, cfg)
	case "s3":
		return openS3(ctx, u, cfg)
	case "gs":
		return openGCS(ctx, u, cfg)
	case "azblob":
		return openAzure(ctx, u, cfg)
	default:
		return nil, fmt.Errorf("%w %q", ErrUnsupportedScheme, u.Scheme)
	}
}

// Info returns the object's display name, size and version.
func (o *Object) Info() rangeio.Info { return o.info }

// Source returns the object as a streamio.Source, named by its display name so the format can be detected.
func (o *Object) Source() streamio.Source {
	return streamio.Source{Reader: o.ReaderAt, Size: o.info.Size, Name: o.info.Name}
}

// Close stops any read in flight and releases the connections.
func (o *Object) Close() error {
	err := o.ReaderAt.Close()
	if o.closeIdle != nil {
		o.closeIdle()
	}
	return err //nolint:wrapcheck // rangeio's error is already specific
}
