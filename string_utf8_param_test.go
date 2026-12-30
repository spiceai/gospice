package gospice

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestBindParametersRefuseAStringThatIsNotUTF8(t *testing.T) {
	type label string
	latin1 := "caf\xe9"

	tests := []struct {
		name  string
		param any
	}{
		{"Latin-1 byte, inferred type", latin1},
		{"Latin-1 byte, StringParam", StringParam(latin1)},
		{"Latin-1 byte, LargeStringParam", LargeStringParam(latin1)},
		{"rune cut short", "caf\xc3"},
		{"lone continuation byte", "\x80"},
		{"UTF-16 surrogate", "\xed\xa0\x80"},
		{"overlong encoding", "\xc0\xaf"},
		{"named string type", label(latin1)},
		{"pointer to a string", &latin1},
		{"sql.NullString", sql.NullString{String: latin1, Valid: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt := &recordCapture{}
			err := (&SpiceClient{}).bindParameters(&ADBCClient{mem: memory.NewGoAllocator()}, stmt, int64(7), tt.param)
			if stmt.rec != nil {
				defer stmt.rec.Release()
				t.Fatalf("bound %s, want it refused before anything is sent; arrow-go's own check of the column: %v",
					tt.name, validateFull(t, stmt.rec.Column(1)))
			}
			if err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
				t.Fatalf("bindParameters error = %v, want one saying the string is not valid UTF-8", err)
			}
			if !strings.Contains(err.Error(), "parameter 1") {
				t.Fatalf("bindParameters error = %v, want it to name parameter 1", err)
			}
		})
	}
}

func TestBindParametersKeepAValidUTF8String(t *testing.T) {
	tests := []struct {
		name  string
		param any
		want  string
	}{
		{"empty", "", ""},
		{"ASCII", "plain", "plain"},
		{"two-byte rune", "café", "café"},
		{"four-byte rune", "\U0001F336", "\U0001F336"},
		{"NUL byte", "a\x00b", "a\x00b"},
		{"replacement character", "\uFFFD", "\uFFFD"},
		{"last code point", "\U0010FFFF", "\U0010FFFF"},
		{"LargeStringParam", LargeStringParam("café"), "café"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			column := bindRecord(t, tt.param).Column(0)
			if err := validateFull(t, column); err != nil {
				t.Fatalf("bound an invalid column: %v", err)
			}
			if got := column.(array.StringLike).Value(0); got != tt.want {
				t.Fatalf("bound %q, want %q", got, tt.want)
			}
		})
	}
}

func validateFull(t *testing.T, column arrow.Array) error {
	t.Helper()
	validator, ok := column.(interface{ ValidateFull() error })
	if !ok {
		t.Fatalf("%T has no ValidateFull", column)
	}
	return validator.ValidateFull()
}
