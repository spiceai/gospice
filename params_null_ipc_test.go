package gospice

import (
	"bytes"
	"database/sql"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// rejectNonNullableNulls is the check arrow-rs RecordBatch::try_new applies
// when a FlightSQL server decodes a parameter IPC batch. Go's ipc.Reader
// is lenient and still returns the batch, so tests apply this explicitly.
func rejectNonNullableNulls(rec arrow.RecordBatch) error {
	for i, field := range rec.Schema().Fields() {
		if !field.Nullable && rec.Column(i).NullN() > 0 {
			return fmt.Errorf("Column '%s' is declared as non-nullable but contains null values", field.Name)
		}
	}
	return nil
}

func ipcRoundTripRecord(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(rec.Schema()))
	if err := w.Write(rec); err != nil {
		return nil, fmt.Errorf("ipc write: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("ipc close: %w", err)
	}

	rdr, err := ipc.NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		return nil, fmt.Errorf("ipc reader: %w", err)
	}
	defer rdr.Release()

	if !rdr.Next() {
		if err := rdr.Err(); err != nil {
			return nil, fmt.Errorf("ipc decode: %w", err)
		}
		return nil, fmt.Errorf("ipc decode: no record batch")
	}
	out := rdr.RecordBatch()
	out.Retain()
	if rdr.Next() {
		out.Release()
		return nil, fmt.Errorf("ipc decode: unexpected extra record batch")
	}
	if err := rdr.Err(); err != nil {
		out.Release()
		return nil, fmt.Errorf("ipc decode: %w", err)
	}
	return out, nil
}

func TestBindParametersTypedNullIPCRoundTrip(t *testing.T) {
	var nilInt64 *int64
	var nilString *string

	tests := []struct {
		name     string
		value    any
		wantType arrow.DataType
	}{
		{"nil *int64", nilInt64, arrow.PrimitiveTypes.Int64},
		{"nil *string", nilString, arrow.BinaryTypes.String},
		{"sql.NullInt64", sql.NullInt64{}, arrow.PrimitiveTypes.Int64},
		{"sql.NullString", sql.NullString{}, arrow.BinaryTypes.String},
		{"sql.NullTime", sql.NullTime{}, arrow.FixedWidthTypes.Timestamp_ns},
		{"sql.Null[int32]", sql.Null[int32]{}, arrow.PrimitiveTypes.Int32},
		{"Param over nil *int64", NewParam((*int64)(nil)), arrow.PrimitiveTypes.Int64},
		{"typed Param over sql.NullString", NewTypedParam(sql.NullString{}, arrow.BinaryTypes.String), arrow.BinaryTypes.String},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := bindRecord(t, tt.value)
			field := rec.Schema().Field(0)
			if field.Name != "$1" {
				t.Errorf("field name = %q, want $1", field.Name)
			}
			if !arrow.TypeEqual(field.Type, tt.wantType) {
				t.Errorf("type = %v, want %v", field.Type, tt.wantType)
			}
			if !field.Nullable {
				t.Errorf("Nullable = false, want true")
			}
			if !rec.Column(0).IsNull(0) {
				t.Errorf("column is not null")
			}
			if err := rejectNonNullableNulls(rec); err != nil {
				t.Errorf("parameter RecordBatch is invalid for FlightSQL IPC: %v", err)
			}

			decoded, err := ipcRoundTripRecord(rec)
			if err != nil {
				t.Fatalf("ipc round-trip: %v", err)
			}
			defer decoded.Release()

			got := decoded.Schema().Field(0)
			if !got.Nullable {
				t.Errorf("ipc-decoded Nullable = false, want true")
			}
			if !arrow.TypeEqual(got.Type, tt.wantType) {
				t.Errorf("ipc-decoded type = %v, want %v", got.Type, tt.wantType)
			}
			if decoded.NumRows() != 1 || decoded.NumCols() != 1 {
				t.Fatalf("ipc-decoded shape = %d rows x %d cols, want 1x1", decoded.NumRows(), decoded.NumCols())
			}
			if !decoded.Column(0).IsNull(0) {
				t.Errorf("ipc-decoded value is not null")
			}
			if err := rejectNonNullableNulls(decoded); err != nil {
				t.Errorf("ipc-decoded RecordBatch is invalid for FlightSQL IPC: %v", err)
			}
		})
	}
}

func TestBindParametersMixedNullAndValueIPCRoundTrip(t *testing.T) {
	rec := bindRecord(t, (*int64)(nil), "ok", sql.Null[int32]{})
	want := []struct {
		nullable bool
		typ      arrow.DataType
		isNull   bool
		value    any
	}{
		{true, arrow.PrimitiveTypes.Int64, true, nil},
		{true, arrow.BinaryTypes.String, false, "ok"},
		{true, arrow.PrimitiveTypes.Int32, true, nil},
	}
	if rec.NumCols() != int64(len(want)) {
		t.Fatalf("cols = %d, want %d", rec.NumCols(), len(want))
	}
	if err := rejectNonNullableNulls(rec); err != nil {
		t.Errorf("parameter RecordBatch is invalid for FlightSQL IPC: %v", err)
	}

	decoded, err := ipcRoundTripRecord(rec)
	if err != nil {
		t.Fatalf("ipc round-trip: %v", err)
	}
	defer decoded.Release()

	for i, tt := range want {
		field := decoded.Schema().Field(i)
		if field.Nullable != tt.nullable {
			t.Errorf("$%d Nullable = %v, want %v", i+1, field.Nullable, tt.nullable)
		}
		if !arrow.TypeEqual(field.Type, tt.typ) {
			t.Errorf("$%d type = %v, want %v", i+1, field.Type, tt.typ)
		}
		col := decoded.Column(i)
		if col.IsNull(0) != tt.isNull {
			t.Errorf("$%d null = %v, want %v", i+1, col.IsNull(0), tt.isNull)
		}
		if tt.isNull {
			continue
		}
		if fmt.Sprint(col.GetOneForMarshal(0)) != fmt.Sprint(tt.value) {
			t.Errorf("$%d value = %v, want %v", i+1, col.GetOneForMarshal(0), tt.value)
		}
	}
}
