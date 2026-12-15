package providerkit

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"time"

	"github.com/AlexAslan/streamio/rangeio"
)

const (
	// OpAttempts is how many times WithRetry runs a failing function.
	OpAttempts   = 3
	opBackoff    = 100 * time.Millisecond
	opBackoffMax = 2 * time.Second
	halfDivisor  = 2
)

// WithRetry runs fn, the probe that opens an object or a whole listing, again after a transient failure.
// Both are idempotent, and rangeio's own retries only cover reads.
//
//nolint:ireturn // generic: it returns whatever fn does.
func WithRetry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	var (
		out T
		err error
	)
	for attempt := range OpAttempts {
		if out, err = fn(); err == nil || !Transient(err) || attempt == OpAttempts-1 {
			return out, err
		}
		wait := min(opBackoff<<attempt, opBackoffMax)
		wait = wait/halfDivisor + rand.N(wait/halfDivisor+1) //nolint:gosec // jitter, not security
		var reqErr *rangeio.RequestError
		if errors.As(err, &reqErr) && reqErr.RetryAfter > wait {
			wait = min(reqErr.RetryAfter, opBackoffMax)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return out, err
		case <-timer.C:
		}
	}
	return out, err
}

// Transient says whether trying again could help: a network failure, a timeout, a throttle or a 5xx, but
// not a missing or forbidden object, a changed version, an insecure URL, a bad certificate, an unknown
// host or a cancelled context.
func Transient(err error) bool {
	switch {
	case errors.Is(err, rangeio.ErrNotFound), errors.Is(err, rangeio.ErrPermission),
		errors.Is(err, rangeio.ErrVersionChanged), errors.Is(err, rangeio.ErrRangeUnsupported),
		errors.Is(err, ErrInsecure), errors.Is(err, ErrTooManyKeys),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		certificateProblem(err), unknownHost(err):
		return false
	}
	var reqErr *rangeio.RequestError
	if errors.As(err, &reqErr) && reqErr.Status != 0 {
		return reqErr.Status == http.StatusRequestTimeout || reqErr.Status == http.StatusTooManyRequests ||
			reqErr.Status >= http.StatusInternalServerError
	}
	return true
}

// certificateProblem reports a TLS verification failure, which a retry cannot fix.
func certificateProblem(err error) bool {
	var (
		verify  *tls.CertificateVerificationError
		unknown x509.UnknownAuthorityError
		host    x509.HostnameError
		invalid x509.CertificateInvalidError
	)
	return errors.As(err, &verify) || errors.As(err, &unknown) || errors.As(err, &host) || errors.As(err, &invalid)
}

// unknownHost reports a DNS answer that the name does not exist, as opposed to a lookup that failed.
func unknownHost(err error) bool {
	var dns *net.DNSError
	return errors.As(err, &dns) && dns.IsNotFound
}
