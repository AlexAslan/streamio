package main

import (
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
)

// errInvalidWorkers is returned when --workers is neither a number nor "auto".
var errInvalidWorkers = errors.New(`--workers must be a number or "auto"`)

// workersValue is the --workers flag: a worker count, or "auto" for one worker per CPU. It stores
// the resolved count straight into an int, so everything downstream still sees a plain number.
type workersValue struct {
	n *int
}

func newWorkersValue(n *int) *workersValue {
	return &workersValue{n: n}
}

func (v *workersValue) String() string {
	if v == nil || v.n == nil {
		return "0"
	}
	return strconv.Itoa(*v.n)
}

func (v *workersValue) Set(s string) error {
	if strings.EqualFold(s, "auto") {
		*v.n = runtime.GOMAXPROCS(0)
		return nil
	}

	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("%w: got %q", errInvalidWorkers, s)
	}
	*v.n = n
	return nil
}

func (v *workersValue) Type() string {
	return "count|auto"
}

// workersUsage is the help text for --workers on commands that read a file.
const workersUsage = "number of concurrent decode workers (0 = default of 1); \"auto\" uses one per CPU"

// convertWorkersUsage is workersUsage plus what a convert caller gives up by asking for more.
const convertWorkersUsage = workersUsage + ". Above 1, JSON output is not in input order"
