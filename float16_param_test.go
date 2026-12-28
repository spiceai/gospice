package gospice

import (
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
)

// Float16Param takes the IEEE 754 binary16 bit pattern (docs/parameterized_queries.md),
// so the bound Arrow value must carry exactly those bits.
func TestBindParametersFloat16Bits(t *testing.T) {
	tests := []struct {
		name string
		bits uint16
		want float32
	}{
		{name: "zero", bits: 0x0000, want: 0},
		{name: "one", bits: 0x3C00, want: 1},
		{name: "one and a half", bits: 0x3E00, want: 1.5},
		{name: "minus two", bits: 0xC000, want: -2},
		{name: "largest finite", bits: 0x7BFF, want: 65504},
		{name: "infinity", bits: 0x7C00, want: float32(math.Inf(1))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := bindRecord(t, Float16Param(tt.bits))
			if got := rec.Schema().Field(0).Type; !arrow.TypeEqual(got, arrow.FixedWidthTypes.Float16) {
				t.Fatalf("bound type = %s, want float16", got)
			}
			got := rec.Column(0).(*array.Float16).Value(0)
			if got.Uint16() != tt.bits || got.Float32() != tt.want {
				t.Fatalf("Float16Param(0x%04X) bound bits 0x%04X (%v), want 0x%04X (%v)",
					tt.bits, got.Uint16(), got.Float32(), tt.bits, tt.want)
			}
		})
	}
}

func TestBindParametersFloat16Num(t *testing.T) {
	rec := bindRecord(t, NewTypedParam(float16.New(1.5), arrow.FixedWidthTypes.Float16))
	got := rec.Column(0).(*array.Float16).Value(0)
	if got.Uint16() != 0x3E00 {
		t.Fatalf("float16.New(1.5) bound bits 0x%04X, want 0x3E00", got.Uint16())
	}
}
