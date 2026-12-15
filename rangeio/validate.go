package rangeio

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

var (
	errBadContentRange  = errors.New("rangeio: unexpected Content-Range")
	errUnexpectedStatus = errors.New("rangeio: unexpected status")
)

// ErrorForStatus maps an HTTP status to the package's sentinel errors, or nil when the status has none.
func ErrorForStatus(status int) error {
	switch status {
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusUnauthorized, http.StatusForbidden:
		return ErrPermission
	case http.StatusPreconditionFailed:
		return ErrVersionChanged
	default:
		return nil
	}
}

// ValidateRange checks that an HTTP response answers the range request for length bytes at off of an
// object total bytes long, returning ErrRangeUnsupported when the server ignored the range.
func ValidateRange(status int, contentRange string, off, length, total int64) error {
	switch status {
	case http.StatusPartialContent:
		want := fmt.Sprintf("bytes %d-%d/%d", off, off+length-1, total)
		if strings.TrimSpace(contentRange) != want {
			return fmt.Errorf("%w: got %q, want %q", errBadContentRange, contentRange, want)
		}
		return nil
	case http.StatusOK:
		// A 200 carries the whole object, which only answers a request for the whole object.
		if off == 0 && length == total {
			return nil
		}
		return ErrRangeUnsupported
	default:
		if err := ErrorForStatus(status); err != nil {
			return err
		}
		return fmt.Errorf("%w %s", errUnexpectedStatus, strconv.Itoa(status))
	}
}
