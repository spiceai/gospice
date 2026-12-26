package gospice

import (
	"errors"
	"fmt"
	"testing"

	"github.com/apache/arrow-adbc/go/adbc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSetMaxRetriesReadsADBCErrorCode(t *testing.T) {
	unavailable := adbc.Error{Code: adbc.StatusIO, VendorCode: int32(codes.Unavailable)}
	tests := []struct {
		name   string
		err    error
		want   codes.Code
		wantOK bool
	}{
		{name: "adbc error value", err: unavailable, want: codes.Unavailable, wantOK: true},
		{name: "adbc error pointer", err: &unavailable, want: codes.Unavailable, wantOK: true},
		{name: "wrapped adbc error", err: fmt.Errorf("error preparing statement: %w", unavailable), want: codes.Unavailable, wantOK: true},
		{name: "adbc error raised by the driver itself", err: adbc.Error{Code: adbc.StatusInvalidArgument}, want: codes.OK, wantOK: true},
		{name: "grpc status", err: status.Error(codes.Internal, "internal"), want: codes.Internal, wantOK: true},
		{name: "plain error", err: errors.New("boom"), want: codes.Unknown, wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := adbcGRPCCode(tt.err)
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("adbcGRPCCode(%v) = %v, %v, want %v, %v", tt.err, got, ok, tt.want, tt.wantOK)
			}
		})
	}
}
