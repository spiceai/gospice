package gospice

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
)

// readCount returns the value of a single-row count(*) result.
func readCount(reader array.RecordReader, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	defer reader.Release()
	var count int64
	rows := 0
	for reader.Next() {
		record := reader.RecordBatch()
		for i := 0; i < int(record.NumRows()); i++ {
			count = record.Column(0).(*array.Int64).Value(i)
			rows++
		}
	}
	if err := reader.Err(); err != nil {
		return 0, err
	}
	if rows != 1 {
		return 0, fmt.Errorf("expected 1 row, got %d", rows)
	}
	return count, nil
}

// readFirstScalar returns the first cell of a single-row result.
func readFirstScalar(reader array.RecordReader, queryErr error) (any, bool, error) {
	if queryErr != nil {
		return nil, false, queryErr
	}
	defer reader.Release()
	rows := 0
	var value any
	isNull := false
	for reader.Next() {
		record := reader.RecordBatch()
		if record.NumCols() < 1 {
			return nil, false, fmt.Errorf("expected at least 1 column, got %d", record.NumCols())
		}
		for i := 0; i < int(record.NumRows()); i++ {
			rows++
			if record.Column(0).IsNull(i) {
				value, isNull = nil, true
				continue
			}
			value, isNull = record.Column(0).GetOneForMarshal(i), false
		}
	}
	if err := reader.Err(); err != nil {
		return nil, false, err
	}
	if rows != 1 {
		return nil, false, fmt.Errorf("expected 1 row, got %d", rows)
	}
	return value, isNull, nil
}

func testTypedNullParameters(t *testing.T, spice *SpiceClient) {
	t.Helper()
	ctx := context.Background()
	tests := []struct {
		name     string
		sql      string
		param    any
		wantNull bool
		want     string
	}{
		{"nil *int64", "SELECT coalesce($1, 7)", (*int64)(nil), false, "7"},
		{"sql.NullInt64", "SELECT coalesce($1, 7)", sql.NullInt64{}, false, "7"},
		{"sql.NullString", "SELECT coalesce($1, 'fallback')", sql.NullString{}, false, "fallback"},
		{"sql.NullTime", "SELECT $1", sql.NullTime{}, true, ""},
		{"sql.Null[int32]", "SELECT coalesce($1, CAST(7 AS INT))", sql.Null[int32]{}, false, "7"},
		{"nil *string", "SELECT coalesce($1, 'fallback')", (*string)(nil), false, "fallback"},
		{"Param over nil *int64", "SELECT coalesce($1, 7)", NewParam((*int64)(nil)), false, "7"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, isNull, err := readFirstScalar(spice.SqlWithParams(ctx, tt.sql, tt.param))
			if err != nil {
				t.Fatalf("SqlWithParams(%q, %T): %v", tt.sql, tt.param, err)
			}
			if isNull != tt.wantNull {
				t.Fatalf("null = %v, want %v (value %v)", isNull, tt.wantNull, got)
			}
			if tt.wantNull {
				return
			}
			if fmt.Sprint(got) != tt.want {
				t.Fatalf("value = %v (%T), want %s", got, got, tt.want)
			}
		})
	}
}

// TestADBCCloudBasicQuery tests basic ADBC query functionality against Spice Cloud
func TestADBCCloudBasicQuery(t *testing.T) {
	// Uses SPICE_FLIGHT_URL and SPICE_HTTP_URL env vars if set
	// e.g., SPICE_FLIGHT_URL="flight.spiceai.io:443" SPICE_HTTP_URL="https://data.spiceai.io"

	spice := NewSpiceClient()
	defer func() {
		if err := spice.Close(); err != nil {
			t.Logf("warning: failed to close SpiceClient: %v", err)
		}
	}()

	ApiKey, exists := os.LookupEnv("SPICE_API_KEY")
	if !exists || ApiKey == "" {
		t.Skip("SPICE_API_KEY not set, skipping cloud authentication test")
	}

	if err := spice.Init(WithApiKey(ApiKey), WithSpiceCloudAddress()); err != nil {
		t.Fatalf("error initializing SpiceClient: %v", err)
	}

	// Check if Spice Cloud is healthy and ready
	ctx := context.Background()
	if !spice.IsSpiceHealthy(ctx) {
		t.Fatal("Spice Cloud is not healthy")
	}
	if !spice.IsSpiceReady(ctx) {
		t.Fatal("Spice Cloud is not ready (check API key)")
	}

	t.Run("Cloud - Simple ADBC Query", func(t *testing.T) {
		reader, err := spice.SqlWithParams(context.Background(), "SELECT 1 as number")
		if err != nil {
			t.Fatalf("error querying: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("number") {
			t.Fatalf("Schema does not have field 'number'")
		}

		for reader.Next() {
			record := reader.RecordBatch()

			if record.NumRows() == 0 {
				t.Fatalf("Expected at least 1 row, got %d", record.NumRows())
			}
		}
	})

	t.Run("Cloud - Parameterized Query", func(t *testing.T) {
		reader, err := spice.SqlWithParams(
			context.Background(),
			"SELECT trip_distance, fare_amount FROM taxi_trips WHERE trip_distance > $1 ORDER BY trip_distance LIMIT 5",
			5.0,
		)
		if err != nil {
			t.Fatalf("error querying: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("trip_distance") {
			t.Fatalf("Schema does not have field 'trip_distance'")
		}
		if !schema.HasField("fare_amount") {
			t.Fatalf("Schema does not have field 'fare_amount'")
		}

		recordCount := 0
		for reader.Next() {
			record := reader.RecordBatch()
			recordCount++

			// Validate trip_distance > 5.0
			tripDistCol := record.Column(0)
			for i := 0; i < int(record.NumRows()); i++ {
				if !tripDistCol.IsNull(i) {
					switch v := tripDistCol.(type) {
					case *array.Float64:
						if v.Value(i) <= 5.0 {
							t.Errorf("Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					case *array.Float32:
						if v.Value(i) <= 5.0 {
							t.Errorf("Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					}
				}
			}

		}

		if recordCount > 5 {
			t.Fatalf("Expected at most 5 records, got %d", recordCount)
		}
	})

	t.Run("Cloud - Multiple Parameter Types", func(t *testing.T) {
		reader, err := spice.SqlWithParams(
			context.Background(),
			"SELECT trip_distance, fare_amount, payment_type FROM taxi_trips WHERE trip_distance > $1 AND fare_amount > $2 AND payment_type = $3 ORDER BY trip_distance LIMIT 10",
			5.0,
			20.0,
			int64(1),
		)
		if err != nil {
			t.Fatalf("error querying: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		fields := []string{"trip_distance", "fare_amount", "payment_type"}
		for _, field := range fields {
			if !schema.HasField(field) {
				t.Fatalf("Schema does not have field '%s'", field)
			}
		}

		recordCount := 0
		for reader.Next() {
			record := reader.RecordBatch()
			recordCount++

			// Validate all parameter conditions
			for i := 0; i < int(record.NumRows()); i++ {
				// trip_distance > 5.0
				tripDistCol := record.Column(0)
				if !tripDistCol.IsNull(i) {
					switch v := tripDistCol.(type) {
					case *array.Float64:
						if v.Value(i) <= 5.0 {
							t.Errorf("Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					case *array.Float32:
						if v.Value(i) <= 5.0 {
							t.Errorf("Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					}
				}

				// fare_amount > 20.0
				fareCol := record.Column(1)
				if !fareCol.IsNull(i) {
					switch v := fareCol.(type) {
					case *array.Float64:
						if v.Value(i) <= 20.0 {
							t.Errorf("Expected fare_amount > 20.0, got %f", v.Value(i))
						}
					case *array.Float32:
						if v.Value(i) <= 20.0 {
							t.Errorf("Expected fare_amount > 20.0, got %f", v.Value(i))
						}
					}
				}

				// payment_type = 1
				paymentTypeCol := record.Column(2)
				if !paymentTypeCol.IsNull(i) {
					switch v := paymentTypeCol.(type) {
					case *array.Int64:
						if v.Value(i) != 1 {
							t.Errorf("Expected payment_type 1, got %d", v.Value(i))
						}
					case *array.Int32:
						if v.Value(i) != 1 {
							t.Errorf("Expected payment_type 1, got %d", v.Value(i))
						}
					}
				}
			}

		}

		if recordCount == 0 {
			t.Log("Note: Query returned 0 rows, which is valid if no data matches the criteria")
		}
	})

	t.Run("Cloud - Typed NULL parameters", func(t *testing.T) {
		testTypedNullParameters(t, spice)
	})
}

// TestADBCLocalParameterizedQuery tests parameterized query functionality with local runtime
func TestADBCLocalParameterizedQuery(t *testing.T) {
	spice := NewSpiceClient()
	defer func() {
		if err := spice.Close(); err != nil {
			t.Logf("warning: failed to close SpiceClient: %v", err)
		}
	}()

	if err := spice.Init(); err != nil {
		t.Fatalf("error initializing SpiceClient: %v", err)
	}

	// Check if local Spice runtime is healthy
	ctx := context.Background()
	if !spice.IsSpiceHealthy(ctx) {
		t.Fatal("local Spice runtime is not healthy")
	}

	t.Run("Local - Parameterized Query with Float", func(t *testing.T) {
		sql := "SELECT trip_distance, fare_amount FROM taxi_trips WHERE trip_distance > $1 ORDER BY trip_distance LIMIT 5"
		reader, err := spice.SqlWithParams(context.Background(), sql, 10.0)
		if err != nil {
			t.Fatalf("error executing parameterized query with float: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("trip_distance") {
			t.Fatalf("Schema does not have field 'trip_distance'")
		}
		if !schema.HasField("fare_amount") {
			t.Fatalf("Schema does not have field 'fare_amount'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()

			// Validate trip_distance is > 10.0 (the parameterized value)
			col0 := record.Column(0)
			for i := 0; i < int(record.NumRows()); i++ {
				rowCount++
				if col0.IsNull(i) {
					continue
				}
				switch v := col0.(type) {
				case *array.Float64:
					if v.Value(i) <= 10.0 {
						t.Errorf("Parameterized query failed: Expected trip_distance > 10.0, got %f", v.Value(i))
					}
				case *array.Float32:
					if v.Value(i) <= 10.0 {
						t.Errorf("Parameterized query failed: Expected trip_distance > 10.0, got %f", v.Value(i))
					}
				}
			}

		}

		if rowCount == 0 {
			t.Fatalf("Expected at least 1 row from parameterized query, got 0")
		}
		if rowCount > 5 {
			t.Fatalf("Expected at most 5 rows (LIMIT 5), got %d", rowCount)
		}
		t.Logf("Parameterized query with float returned %d rows", rowCount)
	})

	t.Run("Local - Parameterized Query with Multiple Parameters", func(t *testing.T) {
		sql := "SELECT trip_distance, fare_amount, payment_type FROM taxi_trips WHERE trip_distance > $1 AND fare_amount > $2 ORDER BY trip_distance, fare_amount LIMIT 3"
		reader, err := spice.SqlWithParams(context.Background(), sql, 5.0, 20.0)
		if err != nil {
			t.Fatalf("error executing parameterized query with multiple params: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("trip_distance") {
			t.Fatalf("Schema does not have field 'trip_distance'")
		}
		if !schema.HasField("fare_amount") {
			t.Fatalf("Schema does not have field 'fare_amount'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()

			// Validate both parameters are correctly applied
			tripDistCol := record.Column(0)
			fareCol := record.Column(1)

			for i := 0; i < int(record.NumRows()); i++ {
				rowCount++

				// Validate trip_distance > 5.0 ($1 parameter)
				if !tripDistCol.IsNull(i) {
					switch v := tripDistCol.(type) {
					case *array.Float64:
						if v.Value(i) <= 5.0 {
							t.Errorf("Parameterized query failed ($1): Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					case *array.Float32:
						if v.Value(i) <= 5.0 {
							t.Errorf("Parameterized query failed ($1): Expected trip_distance > 5.0, got %f", v.Value(i))
						}
					}
				}

				// Validate fare_amount > 20.0 ($2 parameter)
				if !fareCol.IsNull(i) {
					switch v := fareCol.(type) {
					case *array.Float64:
						if v.Value(i) <= 20.0 {
							t.Errorf("Parameterized query failed ($2): Expected fare_amount > 20.0, got %f", v.Value(i))
						}
					case *array.Float32:
						if v.Value(i) <= 20.0 {
							t.Errorf("Parameterized query failed ($2): Expected fare_amount > 20.0, got %f", v.Value(i))
						}
					}
				}
			}

		}

		if rowCount == 0 {
			t.Fatalf("Expected at least 1 row from parameterized query, got 0")
		}
		if rowCount > 3 {
			t.Fatalf("Expected at most 3 rows (LIMIT 3), got %d", rowCount)
		}
		t.Logf("Parameterized query with multiple params returned %d rows", rowCount)
	})

	t.Run("Local - Parameterized Query with String", func(t *testing.T) {
		// Use store_and_fwd_flag which is the string column in taxi_trips (large_utf8)
		// "N" means not a store-and-forward trip, "Y" means it was
		sql := "SELECT trip_distance, fare_amount, store_and_fwd_flag FROM taxi_trips WHERE store_and_fwd_flag = $1 ORDER BY trip_distance LIMIT 5"
		reader, err := spice.SqlWithParams(context.Background(), sql, "N")
		if err != nil {
			t.Fatalf("error executing parameterized query with string: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("store_and_fwd_flag") {
			t.Fatalf("Schema does not have field 'store_and_fwd_flag'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()

			// Validate store_and_fwd_flag matches the string parameter exactly
			flagCol := record.Column(2)
			for i := 0; i < int(record.NumRows()); i++ {
				rowCount++
				if !flagCol.IsNull(i) {
					var flag string
					switch v := flagCol.(type) {
					case *array.String:
						flag = v.Value(i)
					case *array.LargeString:
						flag = v.Value(i)
					}
					if flag != "N" {
						t.Errorf("Parameterized query failed: Expected store_and_fwd_flag 'N', got '%s'", flag)
					}
				}
			}

		}

		if rowCount == 0 {
			t.Fatalf("Expected at least 1 row from parameterized query, got 0")
		}
		if rowCount > 5 {
			t.Fatalf("Expected at most 5 rows (LIMIT 5), got %d", rowCount)
		}
		t.Logf("Parameterized query with string returned %d rows", rowCount)
	})

	t.Run("Local - Parameterized Query with Integer", func(t *testing.T) {
		// Use payment_type which is an integer column (int64)
		// payment_type: 1=Credit Card, 2=Cash, 3=No Charge, 4=Dispute, 0=Unknown
		sql := "SELECT trip_distance, fare_amount, payment_type FROM taxi_trips WHERE payment_type = $1 ORDER BY trip_distance LIMIT 5"
		reader, err := spice.SqlWithParams(context.Background(), sql, int64(1))
		if err != nil {
			t.Fatalf("error executing parameterized query with integer: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("payment_type") {
			t.Fatalf("Schema does not have field 'payment_type'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()

			// Validate payment_type matches the integer parameter exactly
			paymentTypeCol := record.Column(2)
			for i := 0; i < int(record.NumRows()); i++ {
				rowCount++
				if !paymentTypeCol.IsNull(i) {
					switch v := paymentTypeCol.(type) {
					case *array.Int64:
						if v.Value(i) != 1 {
							t.Errorf("Parameterized query failed: Expected payment_type 1, got %d", v.Value(i))
						}
					case *array.Int32:
						if v.Value(i) != 1 {
							t.Errorf("Parameterized query failed: Expected payment_type 1, got %d", v.Value(i))
						}
					}
				}
			}

		}

		if rowCount == 0 {
			t.Fatalf("Expected at least 1 row from parameterized query, got 0")
		}
		if rowCount > 5 {
			t.Fatalf("Expected at most 5 rows (LIMIT 5), got %d", rowCount)
		}
		t.Logf("Parameterized query with integer returned %d rows", rowCount)
	})

	t.Run("Local - Parameterized Query with time.Time", func(t *testing.T) {
		ctx := context.Background()
		want, err := readCount(spice.Sql(ctx,
			"SELECT count(*) FROM taxi_trips WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-31T00:00:00Z'"))
		if err != nil {
			t.Fatalf("error executing literal query: %v", err)
		}
		if want == 0 {
			t.Fatal("expected trips on or after 2024-01-31, got 0")
		}

		sql := "SELECT count(*) FROM taxi_trips WHERE tpep_pickup_datetime >= $1"
		for _, start := range []time.Time{
			time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC),
			time.Date(2024, 1, 30, 19, 0, 0, 0, time.FixedZone("UTC-5", -5*3600)),
		} {
			got, err := readCount(spice.SqlWithParams(ctx, sql, start))
			if err != nil {
				t.Fatalf("error executing parameterized query with %s: %v", start, err)
			}
			if got != want {
				t.Errorf("tpep_pickup_datetime >= %s: expected %d trips, got %d", start, want, got)
			}
		}
	})

	t.Run("Local - Parameterized Query with time.Duration", func(t *testing.T) {
		ctx := context.Background()
		want, err := readCount(spice.Sql(ctx,
			"SELECT count(*) FROM taxi_trips WHERE tpep_dropoff_datetime - tpep_pickup_datetime > INTERVAL '30 minutes'"))
		if err != nil {
			t.Fatalf("error executing literal query: %v", err)
		}
		if want == 0 {
			t.Fatal("expected trips longer than 30 minutes, got 0")
		}

		got, err := readCount(spice.SqlWithParams(ctx,
			"SELECT count(*) FROM taxi_trips WHERE tpep_dropoff_datetime - tpep_pickup_datetime > $1", 30*time.Minute))
		if err != nil {
			t.Fatalf("error executing parameterized query: %v", err)
		}
		if got != want {
			t.Errorf("expected %d trips longer than 30 minutes, got %d", want, got)
		}
	})

	t.Run("Local - Typed NULL parameters", func(t *testing.T) {
		testTypedNullParameters(t, spice)
	})
}

// TestADBCLocalBasicQuery tests basic ADBC query functionality with local Spice runtime
func TestADBCLocalBasicQuery(t *testing.T) {
	spice := NewSpiceClient()
	defer func() {
		if err := spice.Close(); err != nil {
			t.Logf("warning: failed to close SpiceClient: %v", err)
		}
	}()

	if err := spice.Init(); err != nil {
		t.Fatalf("error initializing SpiceClient: %v", err)
	}

	// Check if local Spice runtime is healthy
	ctx := context.Background()
	if !spice.IsSpiceHealthy(ctx) {
		t.Fatal("local Spice runtime is not healthy")
	}

	t.Run("Local - Query Dataset with ADBC", func(t *testing.T) {
		reader, err := spice.SqlWithParams(context.Background(),
			"SELECT trip_distance, fare_amount FROM taxi_trips WHERE trip_distance > 0 ORDER BY trip_distance LIMIT 3")
		if err != nil {
			t.Fatalf("error executing ADBC query: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("trip_distance") {
			t.Fatalf("Schema does not have field 'trip_distance'")
		}
		if !schema.HasField("fare_amount") {
			t.Fatalf("Schema does not have field 'fare_amount'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()

			// Validate trip_distance is positive (query condition)
			col0 := record.Column(0)
			for i := 0; i < int(record.NumRows()); i++ {
				rowCount++
				if col0.IsNull(i) {
					continue
				}
				switch v := col0.(type) {
				case *array.Float64:
					if v.Value(i) <= 0 {
						t.Errorf("Expected trip_distance > 0, got %f", v.Value(i))
					}
				case *array.Float32:
					if v.Value(i) <= 0 {
						t.Errorf("Expected trip_distance > 0, got %f", v.Value(i))
					}
				}
			}

		}

		if rowCount == 0 {
			t.Fatalf("Expected at least 1 row, got 0")
		}
		t.Logf("ADBC query returned %d rows", rowCount)
	})

	t.Run("Local - Simple SELECT 1", func(t *testing.T) {
		reader, err := spice.SqlWithParams(context.Background(), "SELECT 1 as num")
		if err != nil {
			t.Fatalf("error executing ADBC query: %v", err)
		}
		defer reader.Release()

		schema := reader.Schema()
		if !schema.HasField("num") {
			t.Fatalf("Schema does not have field 'num'")
		}

		rowCount := 0
		for reader.Next() {
			record := reader.RecordBatch()
			rowCount += int(record.NumRows())
		}

		if rowCount != 1 {
			t.Fatalf("Expected exactly 1 row for SELECT 1, got %d", rowCount)
		}
	})
}

// TestParameterTypes tests different parameter types
func TestParameterTypes(t *testing.T) {
	tests := []struct {
		name  string
		value interface{}
	}{
		{"int32", int32(42)},
		{"int64", int64(9223372036854775807)},
		{"float32", float32(3.14)},
		{"float64", float64(2.718281828)},
		{"string", "hello world"},
		{"bool", true},
		{"uint32", uint32(123)},
		{"uint64", uint64(456)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataType, err := inferArrowType(tt.value)
			if err != nil {
				t.Fatalf("error inferring type for %v: %v", tt.value, err)
			}
			if dataType == nil {
				t.Fatalf("got nil data type for %v", tt.value)
			}
		})
	}
}
