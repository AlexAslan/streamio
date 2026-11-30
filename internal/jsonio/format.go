// JSON value-rendering helpers, kept beside the encoder so every JSON-producing path renders a
// given value the same way.
package jsonio

import (
	"errors"

	"github.com/AlexAslan/streamio/internal/textfmt"
)

// Bits32 and Bits64 select the precision WriteFloat and AppendFloat format at.
const (
	Bits32 = textfmt.Bits32
	Bits64 = textfmt.Bits64
)

// ErrNonFinite is returned for NaN and ±Inf, which have no JSON number representation.
var ErrNonFinite = errors.New("json: unsupported value: non-finite float")

// AppendFloat formats f exactly as encoding/json's floatEncoder does and appends it to dst.
func AppendFloat(dst []byte, f float64, bitSize int) []byte {
	return textfmt.AppendFloat(dst, f, bitSize)
}

// AppendDate appends a day count since the Unix epoch to dst as an ISO-8601 calendar date.
func AppendDate(dst []byte, days int64) []byte {
	return textfmt.AppendDate(dst, days)
}

// AppendTimestampMillis appends an epoch timestamp in milliseconds to dst as an ISO-8601 instant.
func AppendTimestampMillis(dst []byte, v int64) []byte {
	return textfmt.AppendTimestampMillis(dst, v)
}

// AppendTimestampMicros appends an epoch timestamp in microseconds to dst as an ISO-8601 instant.
func AppendTimestampMicros(dst []byte, v int64) []byte {
	return textfmt.AppendTimestampMicros(dst, v)
}

// AppendTimestampNanos appends an epoch timestamp in nanoseconds to dst as an ISO-8601 instant.
func AppendTimestampNanos(dst []byte, v int64) []byte {
	return textfmt.AppendTimestampNanos(dst, v)
}
