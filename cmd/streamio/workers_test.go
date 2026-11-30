package main

import (
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWorkersValue_Set(t *testing.T) {
	tests := []struct {
		in      string
		want    int
		wantErr bool
	}{
		{in: "auto", want: runtime.GOMAXPROCS(0)},
		{in: "AUTO", want: runtime.GOMAXPROCS(0)},
		{in: "4", want: 4},
		{in: "0", want: 0},
		{in: "many", wantErr: true},
		{in: "", wantErr: true},
		{in: "2.5", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			var n int
			err := newWorkersValue(&n).Set(tt.in)

			if tt.wantErr {
				require.ErrorIs(t, err, errInvalidWorkers)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, n)
		})
	}
}

func TestConvertAndStatsAcceptWorkersAuto(t *testing.T) {
	for name, cmd := range map[string]interface {
		ParseFlags([]string) error
	}{"convert": getConvertCmd(), "stats": getStatsCmd()} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, cmd.ParseFlags([]string{"--workers", "auto"}))
		})
	}

	cmd := getConvertCmd()
	require.NoError(t, cmd.ParseFlags([]string{"--workers", "auto"}))
	assert.Equal(t, strconv.Itoa(runtime.GOMAXPROCS(0)), cmd.Flags().Lookup("workers").Value.String())

	require.Error(t, getConvertCmd().ParseFlags([]string{"--workers", "lots"}))
}
