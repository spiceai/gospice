package gospice

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func decimal256FromString(t *testing.T, digits string) decimal256.Num {
	t.Helper()
	num, err := decimal256.FromString(digits, 76, 0)
	if err != nil {
		t.Fatalf("decimal256.FromString(%q): %v", digits, err)
	}
	return num
}

func TestBindParametersRefuseAValueItsTypeCannotHold(t *testing.T) {
	year300000 := time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC)
	yearMinus300000 := time.Date(-300000, 1, 1, 0, 0, 0, 0, time.UTC)
	year300Billion := time.Date(300_000_000_000, 1, 1, 0, 0, 0, 0, time.UTC)
	tenTo38 := decimal128.FromBigInt(decimal256FromString(t, "1"+strings.Repeat("0", 38)).BigInt())
	var tenTo38LE [16]byte
	for i, b := range tenTo38.BigInt().Bytes() {
		tenTo38LE[len(tenTo38.BigInt().Bytes())-1-i] = b
	}

	tests := []struct {
		name    string
		param   any
		wantErr string
	}{
		{"Decimal128 12345 as precision 3", DecimalParam(decimal128.FromI64(12345), 3, 0), "cannot convert a coefficient of 5 digits to a decimal128 of precision 3"},
		{"Decimal128 -12345 as precision 3", DecimalParam(decimal128.FromI64(-12345), 3, 0), "cannot convert a coefficient of 5 digits to a decimal128 of precision 3"},
		{"Decimal128 1000 as precision 3", DecimalParam(decimal128.FromI64(1000), 3, 2), "cannot convert a coefficient of 4 digits to a decimal128 of precision 3"},
		{"Decimal128 10^38 as precision 38", DecimalParam(tenTo38, 38, 0), "cannot convert a coefficient of 39 digits to a decimal128 of precision 38"},
		{"Decimal128 10^38, inferred type", tenTo38, "cannot convert a coefficient of 39 digits to a decimal128 of precision 38"},
		{"Decimal128 bytes of 10^38", Decimal128Param(tenTo38LE, 38, 0), "cannot convert a coefficient of 39 digits to a decimal128 of precision 38"},
		{"Decimal128 -2^127 as precision 38", DecimalParam(decimal128.New(math.MinInt64, 0), 38, 0), "cannot convert a coefficient of 39 digits to a decimal128 of precision 38"},
		{"Decimal128 bytes of -2^127, inferred type", [16]byte{15: 0x80}, "cannot convert a coefficient of 39 digits to a decimal128 of precision 38"},
		{"Decimal256 -2^255 as precision 76", DecimalParam(decimal256.New(1<<63, 0, 0, 0), 76, 0), "cannot convert a coefficient of 77 digits to a decimal256 of precision 76"},
		{"Decimal256 12345 as precision 3", DecimalParam(decimal256.FromI64(12345), 3, 0), "cannot convert a coefficient of 5 digits to a decimal256 of precision 3"},
		{"Decimal256 10^76, inferred type", decimal256FromString(t, "1"+strings.Repeat("0", 75)).Mul(decimal256.FromI64(10)), "cannot convert a coefficient of 77 digits to a decimal256 of precision 76"},
		{"Timestamp microseconds, year 300000", NewTypedParam(year300000, arrow.FixedWidthTypes.Timestamp_us), "cannot convert 300000-01-01T00:00:00Z to a microsecond timestamp: outside "},
		{"Timestamp microseconds, year -300000", NewTypedParam(yearMinus300000, &arrow.TimestampType{Unit: arrow.Microsecond}), " to a microsecond timestamp: outside "},
		{"Timestamp milliseconds, year 300 billion", NewTypedParam(year300Billion, arrow.FixedWidthTypes.Timestamp_ms), " to a millisecond timestamp: outside "},
		{"Timestamp nanoseconds, year 2263", NewTypedParam(time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC), arrow.FixedWidthTypes.Timestamp_ns), "cannot convert 2263-01-01T00:00:00Z to a nanosecond timestamp: outside "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := &recordCapture{}
			err := (&SpiceClient{}).bindParameters(&ADBCClient{mem: memory.NewGoAllocator()}, stmt, int64(7), tt.param)
			if stmt.rec != nil {
				column := stmt.rec.Column(1).String()
				stmt.rec.Release()
				t.Fatalf("bound %s as %s, want it refused before anything is sent", tt.name, column)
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

func TestBindParametersKeepAValueAtTheEdgeOfItsType(t *testing.T) {
	maxDecimal38 := decimal128.FromBigInt(decimal256FromString(t, strings.Repeat("9", 38)).BigInt())
	maxDecimal76 := decimal256FromString(t, strings.Repeat("9", 76))
	maxMicro := time.UnixMicro(1<<63 - 1).UTC()
	minMicro := time.UnixMicro(-1 << 63).UTC()
	maxMilli := time.UnixMilli(1<<63 - 1).UTC()

	tests := []struct {
		name  string
		param any
		want  func(arrow.Array) bool
	}{
		{"Decimal128 999 as precision 3", DecimalParam(decimal128.FromI64(999), 3, 0), func(a arrow.Array) bool {
			return a.(*array.Decimal128).Value(0) == decimal128.FromI64(999)
		}},
		{"Decimal128 -999 as precision 3", DecimalParam(decimal128.FromI64(-999), 3, 0), func(a arrow.Array) bool {
			return a.(*array.Decimal128).Value(0) == decimal128.FromI64(-999)
		}},
		{"Decimal128 38 nines", DecimalParam(maxDecimal38, 38, 0), func(a arrow.Array) bool {
			return a.(*array.Decimal128).Value(0) == maxDecimal38
		}},
		{"Decimal128 -38 nines, inferred type", maxDecimal38.Negate(), func(a arrow.Array) bool {
			return a.(*array.Decimal128).Value(0) == maxDecimal38.Negate()
		}},
		{"Decimal256 76 nines", DecimalParam(maxDecimal76, 76, 0), func(a arrow.Array) bool {
			return a.(*array.Decimal256).Value(0) == maxDecimal76
		}},
		{"Timestamp microseconds, last instant", NewTypedParam(maxMicro, arrow.FixedWidthTypes.Timestamp_us), func(a arrow.Array) bool {
			return int64(a.(*array.Timestamp).Value(0)) == 1<<63-1
		}},
		{"Timestamp microseconds, first instant", NewTypedParam(minMicro, arrow.FixedWidthTypes.Timestamp_us), func(a arrow.Array) bool {
			return int64(a.(*array.Timestamp).Value(0)) == -1<<63
		}},
		{"Timestamp milliseconds, last instant", NewTypedParam(maxMilli, arrow.FixedWidthTypes.Timestamp_ms), func(a arrow.Array) bool {
			return int64(a.(*array.Timestamp).Value(0)) == 1<<63-1
		}},
		{"Timestamp seconds, year 300000", NewTypedParam(time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC), arrow.FixedWidthTypes.Timestamp_s), func(a arrow.Array) bool {
			return int64(a.(*array.Timestamp).Value(0)) == time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := &recordCapture{}
			if err := (&SpiceClient{}).bindParameters(&ADBCClient{mem: memory.NewGoAllocator()}, stmt, tt.param); err != nil {
				t.Fatalf("bindParameters: %v", err)
			}
			defer stmt.rec.Release()
			if column := stmt.rec.Column(0); !tt.want(column) {
				t.Fatalf("bound %s as %s", tt.name, column)
			}
		})
	}
}
