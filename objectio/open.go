package objectio

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio/providerkit"
	"github.com/AlexAslan/streamio/rangeio"
)

var (
	// ErrUnsupportedScheme is returned for a URL scheme with no provider: pass one with WithProviders.
	ErrUnsupportedScheme = errors.New("objectio: no provider for this URL scheme")
	// ErrInsecure is returned for an http:// URL, or a redirect to one, unless WithAllowInsecure is set.
	ErrInsecure = providerkit.ErrInsecure

	errInvalidURL = providerkit.ErrInvalidURL
)

// Provider reads objects from one kind of store, such as S3, for the URLs of one scheme.
type Provider interface {
	// Scheme returns the URL scheme the provider serves, such as "s3".
	Scheme() string
	// Open reads the size and version of the object at u and returns what rangeio needs to read it.
	Open(ctx context.Context, u *url.URL, s Settings) (Opened, error)
	// List returns the objects matching a pattern, given the part of the URL after "scheme://".
	List(ctx context.Context, rest string, s Settings) ([]Entry, error)
}

// Opened is what a Provider returns for an object: how to read ranges of it, what it is and how to let go.
type Opened struct {
	// Reader fetches byte ranges of the object, pinned to the version seen at open.
	Reader rangeio.RangeReader
	// Close releases the provider's connections; it may be nil.
	Close func()
	// Info is the display name, size and version.
	Info rangeio.Info
}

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

	var op Opened
	scheme := strings.ToLower(u.Scheme)
	if scheme == schemeHTTPS || scheme == schemeHTTP {
		op, err = openHTTP(ctx, u, cfg)
	} else {
		p, ok := cfg.providers[scheme]
		if !ok {
			return nil, fmt.Errorf("%w %q", ErrUnsupportedScheme, u.Scheme)
		}
		op, err = p.Open(ctx, u, cfg.settings())
	}
	if err != nil {
		return nil, err
	}

	ropts := append([]rangeio.Option{rangeio.WithWorkers(cfg.workers)}, cfg.reader...)
	ra, err := rangeio.New(ctx, op.Info, op.Reader, ropts...)
	if err != nil {
		if op.Close != nil {
			op.Close()
		}
		return nil, fmt.Errorf("objectio: %w", err)
	}
	return &Object{ReaderAt: ra, closeIdle: op.Close, info: op.Info}, nil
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
