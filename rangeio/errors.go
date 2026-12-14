package rangeio

import (
	"errors"
	"fmt"
	"time"
)

// ErrNotFound is returned when the object does not exist.
var ErrNotFound = errors.New("rangeio: object not found")

// ErrPermission is returned when the caller is not allowed to read the object.
var ErrPermission = errors.New("rangeio: permission denied")

// ErrVersionChanged is returned when the object was replaced after the ReaderAt was opened.
var ErrVersionChanged = errors.New("rangeio: object changed while reading")

// ErrRangeUnsupported is returned when the server does not honour byte-range requests.
var ErrRangeUnsupported = errors.New("rangeio: server does not support range requests")

// ErrClosed is returned when a ReaderAt is read after Close.
var ErrClosed = errors.New("rangeio: reader closed")

// RequestError describes a failed range request without exposing the URL it was sent to.
type RequestError struct {
	Err  error
	Op   string
	Name string
	Off  int64
	Len  int64
	// RetryAfter is the delay the server asked for, zero if it did not ask.
	RetryAfter time.Duration
	Status     int
}

// Error describes the failed request by operation, display name and range.
func (e *RequestError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("rangeio: %s %s [%d+%d]: status %d: %v", e.Op, e.Name, e.Off, e.Len, e.Status, e.Err)
	}
	return fmt.Sprintf("rangeio: %s %s [%d+%d]: %v", e.Op, e.Name, e.Off, e.Len, e.Err)
}

// Unwrap returns the underlying error, so errors.Is matches the package's sentinel errors.
func (e *RequestError) Unwrap() error { return e.Err }
