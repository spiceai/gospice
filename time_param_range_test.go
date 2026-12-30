package gospice

import (
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// A time of day is 0 (inclusive) to 24 hours (exclusive):
// https://github.com/apache/arrow/blob/apache-arrow-18.0.0/format/Schema.fbs#L266-L268
func TestBindParametersRefuseATimeOutsideTheDay(t *testing.T) {
	tests := []struct {
		name    string
		param   any
		wantErr string
	}{
		{"Time32 seconds, -1", Time32Param(-1, arrow.Second), "cannot convert -1 to a time of day in seconds: outside 0 to 86399"},
		{"Time32 seconds, 24 hours", Time32Param(86_400, arrow.Second), "cannot convert 86400 to a time of day in seconds: outside 0 to 86399"},
		{"Time32 seconds, lowest", Time32Param(math.MinInt32, arrow.Second), "cannot convert -2147483648 to a time of day in seconds: outside 0 to 86399"},
		{"Time32 milliseconds, 24 hours", Time32Param(86_400_000, arrow.Millisecond), "cannot convert 86400000 to a time of day in milliseconds: outside 0 to 86399999"},
		{"Time32 milliseconds, -1, inferred type", arrow.Time32(-1), "cannot convert -1 to a time of day in milliseconds: outside 0 to 86399999"},
		{"Time64 microseconds, -1", Time64Param(-1, arrow.Microsecond), "cannot convert -1 to a time of day in microseconds: outside 0 to 86399999999"},
		{"Time64 microseconds, 24 hours", Time64Param(86_400_000_000, arrow.Microsecond), "cannot convert 86400000000 to a time of day in microseconds: outside 0 to 86399999999"},
		{"Time64 microseconds, 24 hours, inferred type", arrow.Time64(86_400_000_000), "cannot convert 86400000000 to a time of day in microseconds: outside 0 to 86399999999"},
		{"Time64 nanoseconds, -1", Time64Param(-1, arrow.Nanosecond), "cannot convert -1 to a time of day in nanoseconds: outside 0 to 86399999999999"},
		{"Time64 nanoseconds, 24 hours", Time64Param(86_400_000_000_000, arrow.Nanosecond), "cannot convert 86400000000000 to a time of day in nanoseconds: outside 0 to 86399999999999"},
		{"Time64 nanoseconds, highest", Time64Param(math.MaxInt64, arrow.Nanosecond), "cannot convert 9223372036854775807 to a time of day in nanoseconds: outside 0 to 86399999999999"},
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

func TestBindParametersKeepATimeWithinTheDay(t *testing.T) {
	tests := []struct {
		name  string
		param any
		want  int64
	}{
		{"Time32 seconds, midnight", Time32Param(0, arrow.Second), 0},
		{"Time32 seconds, last", Time32Param(86_399, arrow.Second), 86_399},
		{"Time32 milliseconds, last", Time32Param(86_399_999, arrow.Millisecond), 86_399_999},
		{"Time32 milliseconds, last, inferred type", arrow.Time32(86_399_999), 86_399_999},
		{"Time64 microseconds, midnight", Time64Param(0, arrow.Microsecond), 0},
		{"Time64 microseconds, last", Time64Param(86_399_999_999, arrow.Microsecond), 86_399_999_999},
		{"Time64 microseconds, last, inferred type", arrow.Time64(86_399_999_999), 86_399_999_999},
		{"Time64 nanoseconds, last", Time64Param(86_399_999_999_999, arrow.Nanosecond), 86_399_999_999_999},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got int64
			switch column := bindRecord(t, tt.param).Column(0).(type) {
			case *array.Time32:
				got = int64(column.Value(0))
			case *array.Time64:
				got = int64(column.Value(0))
			default:
				t.Fatalf("bound a %T", column)
			}
			if got != tt.want {
				t.Fatalf("bound %d, want %d", got, tt.want)
			}
		})
	}
}
