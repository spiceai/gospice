package gospice

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

// submittedParameters submits params through QueryWithParams against a local
// Flight server and returns the "parameters" member of the request it received.
func submittedParameters(t *testing.T, params ...any) (parameters string, calls int, err error) {
	t.Helper()

	var submitted struct {
		Parameters json.RawMessage `json:"parameters"`
	}
	srv := newAsyncTestServer()
	srv.on(actionSubmitAsyncQuery, func(body []byte) ([]byte, error) {
		if err := json.Unmarshal(body, &submitted); err != nil {
			t.Errorf("submitted request body %s is not JSON: %v", body, err)
		}
		return []byte(`{"query_id":"q-params","status":"PENDING"}`), nil
	})
	spice := newAsyncTestClient(t, startAsyncTestServer(t, srv))

	_, err = spice.QueryWithParams(context.Background(), "SELECT * FROM t WHERE a = $1", params...)
	return string(submitted.Parameters), srv.callCount(actionSubmitAsyncQuery), err
}

// The runtime binds each async query parameter from a JSON string, number,
// boolean or null, and fails the job on an array or object:
// https://github.com/spiceai/spiceai/blob/trunk/crates/runtime-datafusion/src/param_utils.rs
func TestAsyncQueryWithParamsSendsScalars(t *testing.T) {
	id := int64(7)
	type vendorID int64

	cases := []struct {
		name   string
		params []any
		want   string
	}{
		{"plain values", []any{42, "a", true, 1.5, nil}, `[42,"a",true,1.5,null]`},
		{"typed Param helpers", []any{Int64Param(42), StringParam("a"), BoolParam(true), Float64Param(1.5)}, `[42,"a",true,1.5]`},
		{"NewParam and NullParam", []any{NewParam("a"), NullParam()}, `["a",null]`},
		{"sql.Null types", []any{sql.NullInt64{Int64: 7, Valid: true}, sql.NullString{}, sql.Null[float64]{V: 1.5, Valid: true}}, `[7,null,1.5]`},
		{"Param holding a sql.Null type", []any{NewParam(sql.NullString{String: "a", Valid: true})}, `["a"]`},
		{"pointers and named types", []any{&id, (*int64)(nil), vendorID(9)}, `[7,null,9]`},
		{"time.Time stays a JSON string", []any{time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC)}, `["2024-01-31T00:00:00Z"]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := submittedParameters(t, tc.params...)
			if err != nil {
				t.Fatalf("QueryWithParams returned %v", err)
			}
			if got != tc.want {
				t.Errorf("submitted parameters = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestAsyncQueryWithParamsRejectsNonScalars(t *testing.T) {
	cases := []struct {
		name  string
		param any
	}{
		{"slice", []string{"a", "b"}},
		{"map", map[string]int{"a": 1}},
		{"struct", struct{ A int }{1}},
		{"decimal128.Num", decimal128.FromI64(5)},
		{"Decimal128Param", Decimal128Param([16]byte{5}, 38, 10)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, calls, err := submittedParameters(t, "first", tc.param)
			if err == nil {
				t.Fatalf("QueryWithParams submitted parameters %s, want an error", got)
			}
			if calls != 0 {
				t.Errorf("SubmitAsyncQuery was called %d times, want 0", calls)
			}
			if !strings.Contains(err.Error(), "parameter $2") {
				t.Errorf("error %q does not name parameter $2", err)
			}
		})
	}
}
