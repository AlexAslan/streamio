package benchdata

import (
	"fmt"
	"os"
)

// ScaleEnv is the environment variable that picks how big the benchmark inputs are.
const ScaleEnv = "STREAMIO_BENCH_SCALE"

// Scale says how big the benchmark inputs are.
type Scale string

// The sizes ScaleEnv accepts.
const (
	// CI is small and quick, for the pull-request comparison.
	CI Scale = "ci"
	// Local is the default, sized for a developer's machine.
	Local Scale = "local"
	// Large is the size at which large-input behaviour shows, such as spooling or millions of rows.
	Large Scale = "large"
)

// Current returns the scale ScaleEnv names, Local when it is unset. An unknown value panics, so a typo does not quietly
// run the wrong size.
func Current() Scale {
	switch s := Scale(os.Getenv(ScaleEnv)); s {
	case "":
		return Local
	case CI, Local, Large:
		return s
	default:
		panic(fmt.Sprintf("%s=%q: want %q, %q or %q", ScaleEnv, string(s), CI, Local, Large))
	}
}

// Pick returns the value for the current scale.
func Pick[T any](ci, local, large T) T { //nolint:ireturn // T is the caller's own type
	if s := Current(); s == CI {
		return ci
	} else if s == Large {
		return large
	}
	return local
}
