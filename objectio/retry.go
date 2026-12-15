package objectio

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/AlexAslan/streamio/rangeio"
)

const (
	opAttempts   = 3
	opBackoff    = 100 * time.Millisecond
	opBackoffMax = 2 * time.Second
	halfDivisor  = 2
)

// withRetry runs fn, the probe that opens an object or a whole listing, again after a transient failure.
// Both are idempotent, and rangeio's own retries only cover reads.
//
//nolint:ireturn // generic: it returns whatever fn does.
func withRetry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	var (
		out T
		err error
	)
	for attempt := range opAttempts {
		if out, err = fn(); err == nil || !transient(err) || attempt == opAttempts-1 {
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

// transient says whether trying again could help: a network failure, a timeout, a throttle or a 5xx, but
// not a missing or forbidden object, a changed version, an insecure URL or a cancelled context.
func transient(err error) bool {
	switch {
	case errors.Is(err, rangeio.ErrNotFound), errors.Is(err, rangeio.ErrPermission),
		errors.Is(err, rangeio.ErrVersionChanged), errors.Is(err, rangeio.ErrRangeUnsupported),
		errors.Is(err, ErrInsecure), errors.Is(err, ErrUnsupportedScheme), errors.Is(err, ErrProviderNotBuilt),
		errors.Is(err, ErrTooManyKeys), errors.Is(err, errInvalidURL),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return false
	}
	var reqErr *rangeio.RequestError
	if errors.As(err, &reqErr) && reqErr.Status != 0 {
		return reqErr.Status == http.StatusRequestTimeout || reqErr.Status == http.StatusTooManyRequests ||
			reqErr.Status >= http.StatusInternalServerError
	}
	return true
}
