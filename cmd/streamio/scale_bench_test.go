package main

import (
	"fmt"
	"os"
)

// benchScale mirrors internal/benchdata.Pick. The CLI is its own module and cannot import core's internal packages.
func benchScale[T any](ci, local, large T) T { //nolint:ireturn // T is the caller's own type
	switch s := os.Getenv("STREAMIO_BENCH_SCALE"); s {
	case "ci":
		return ci
	case "large":
		return large
	case "", "local":
		return local
	default:
		panic(fmt.Sprintf("STREAMIO_BENCH_SCALE=%q: want ci, local or large", s))
	}
}
