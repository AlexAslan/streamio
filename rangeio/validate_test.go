package rangeio_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

const msgBadRange = "unexpected Content-Range"

func TestValidateRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		contentRange string
		wantMsg      string
		status       int
		off          int64
		length       int64
		total        int64
	}{
		{name: "exact partial", status: 206, contentRange: "bytes 100-199/1000", off: 100, length: 100, total: 1000},
		{name: "partial at the end", status: 206, contentRange: "bytes 900-999/1000", off: 900, length: 100, total: 1000},
		{name: "whole object as 200", status: 200, off: 0, length: 1000, total: 1000},
		{name: "range ignored", status: 200, off: 100, length: 100, total: 1000, wantErr: rangeio.ErrRangeUnsupported},
		{
			name: "wrong start", status: 206, contentRange: "bytes 0-99/1000", off: 100, length: 100, total: 1000,
			wantMsg: msgBadRange,
		},
		{
			name: "wrong end", status: 206, contentRange: "bytes 100-150/1000", off: 100, length: 100, total: 1000,
			wantMsg: msgBadRange,
		},
		{
			name: "wrong total", status: 206, contentRange: "bytes 100-199/2000", off: 100, length: 100, total: 1000,
			wantMsg: msgBadRange,
		},
		{
			name: "missing header", status: 206, off: 100, length: 100, total: 1000,
			wantMsg: msgBadRange,
		},
		{name: "not found", status: 404, off: 0, length: 10, total: 10, wantErr: rangeio.ErrNotFound},
		{name: "forbidden", status: 403, off: 0, length: 10, total: 10, wantErr: rangeio.ErrPermission},
		{name: "unauthorized", status: 401, off: 0, length: 10, total: 10, wantErr: rangeio.ErrPermission},
		{name: "precondition failed", status: 412, off: 0, length: 10, total: 10, wantErr: rangeio.ErrVersionChanged},
		{name: "other status", status: 500, off: 0, length: 10, total: 10, wantMsg: "unexpected status 500"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := rangeio.ValidateRange(tt.status, tt.contentRange, tt.off, tt.length, tt.total)
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			case tt.wantMsg != "":
				require.ErrorContains(t, err, tt.wantMsg)
			default:
				require.NoError(t, err)
			}
		})
	}
}
