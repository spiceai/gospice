package gospice

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestBindRefusesTypesArrowDoesNotDefine(t *testing.T) {
	tests := []struct {
		name    string
		param   Param
		wantErr string
	}{
		{"Time32 microseconds", Time32Param(1, arrow.Microsecond), "a Time32 parameter holds seconds or milliseconds, not microseconds"},
		{"Time32 nanoseconds", Time32Param(1, arrow.Nanosecond), "a Time32 parameter holds seconds or milliseconds, not nanoseconds"},
		{"Time64 seconds", Time64Param(1, arrow.Second), "a Time64 parameter holds microseconds or nanoseconds, not seconds"},
		{"Time64 milliseconds", Time64Param(1, arrow.Millisecond), "a Time64 parameter holds microseconds or nanoseconds, not milliseconds"},
		{"Time32 unknown unit", Time32Param(1, arrow.TimeUnit(9)), "not time unit 9"},
		{"Time32 typed NULL", NewTypedParam(nil, &arrow.Time32Type{Unit: arrow.Microsecond}), "a Time32 parameter holds seconds or milliseconds"},
		{"Timestamp unknown unit", TimestampParam(1, arrow.TimeUnit(9), ""), "a Timestamp parameter has no time unit 9"},
		{"Timestamp negative unit", TimestampParam(1, arrow.TimeUnit(-1), "UTC"), "a Timestamp parameter has no time unit -1"},
		{"Duration unknown unit", DurationParam(1, arrow.TimeUnit(4)), "a Duration parameter has no time unit 4"},
		{"Decimal128 precision 39", Decimal128Param([16]byte{1}, 39, 2), "a Decimal128 parameter has a precision of 1 to 38, not 39"},
		{"Decimal128 precision 0", Decimal128Param([16]byte{1}, 0, 0), "a Decimal128 parameter has a precision of 1 to 38, not 0"},
		{"Decimal128 scale above precision", Decimal128Param([16]byte{1}, 5, 9), "a Decimal128 parameter cannot have a scale (9) greater than its precision (5)"},
		{"Decimal128 Num precision 39", DecimalParam(decimal128.FromI64(1), 39, 2), "a Decimal128 parameter has a precision of 1 to 38, not 39"},
		{"Decimal256 precision 77", Decimal256Param([32]byte{1}, 77, 2), "a Decimal256 parameter has a precision of 1 to 76, not 77"},
		{"Decimal256 scale above precision", Decimal256Param([32]byte{1}, 5, 9), "a Decimal256 parameter cannot have a scale (9) greater than its precision (5)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := &recordCapture{}
			err := (&SpiceClient{}).bindParameters(&ADBCClient{mem: memory.NewGoAllocator()}, stmt, int64(7), tt.param)
			if stmt.rec != nil {
				stmt.rec.Release()
				t.Fatalf("bound a %s parameter, want it refused before anything is sent", tt.name)
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("bindParameters error = %v, want one containing %q", err, tt.wantErr)
			}
			if !strings.Contains(err.Error(), "parameter 1") {
				t.Fatalf("bindParameters error = %v, want it to name parameter 1", err)
			}
		})
	}
}

func TestBindAcceptsTheTypesArrowDefines(t *testing.T) {
	params := []Param{
		Time32Param(1, arrow.Second),
		Time32Param(1, arrow.Millisecond),
		Time64Param(1, arrow.Microsecond),
		Time64Param(1, arrow.Nanosecond),
		TimestampParam(1, arrow.Second, ""),
		TimestampParam(1, arrow.Nanosecond, "Europe/Paris"),
		DurationParam(1, arrow.Second),
		DurationParam(1, arrow.Nanosecond),
		Decimal128Param([16]byte{1}, 1, 0),
		Decimal128Param([16]byte{1}, 38, 38),
		Decimal128Param([16]byte{1}, 5, -3),
		Decimal256Param([32]byte{1}, 76, 10),
		NewTypedParam(nil, &arrow.Time64Type{Unit: arrow.Nanosecond}),
	}
	for _, param := range params {
		rec := bindRecord(t, param)
		if got := rec.Schema().Field(0).Type; !arrow.TypeEqual(got, param.Type) {
			t.Errorf("bound %s as %s", param.Type, got)
		}
	}
}
