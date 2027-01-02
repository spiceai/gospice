package gospice

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// preparedServer is a Flight SQL server that prepares any statement, accepts
// its bound parameters and answers it with one batch of three Int64 rows.
type preparedServer struct {
	flightsql.BaseServer
}

var preparedSchema = arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)

func (s *preparedServer) CreatePreparedStatement(context.Context, flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	return flightsql.ActionCreatePreparedStatementResult{Handle: []byte("stmt"), DatasetSchema: preparedSchema}, nil
}

func (s *preparedServer) ClosePreparedStatement(context.Context, flightsql.ActionClosePreparedStatementRequest) error {
	return nil
}

func (s *preparedServer) DoPutPreparedStatementQuery(_ context.Context, cmd flightsql.PreparedStatementQuery, rdr flight.MessageReader, _ flight.MetadataWriter) ([]byte, error) {
	for rdr.Next() {
	}
	return cmd.GetPreparedStatementHandle(), rdr.Err()
}

func (s *preparedServer) GetFlightInfoPreparedStatement(_ context.Context, _ flightsql.PreparedStatementQuery, desc *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	return &flight.FlightInfo{
		FlightDescriptor: desc,
		Endpoint:         []*flight.FlightEndpoint{{Ticket: &flight.Ticket{Ticket: desc.Cmd}}},
	}, nil
}

func (s *preparedServer) DoGetPreparedStatement(context.Context, flightsql.PreparedStatementQuery) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.AppendValues([]int64{1, 2, 3}, nil)
	col := bldr.NewInt64Array()
	defer col.Release()

	ch := make(chan flight.StreamChunk, 1)
	ch <- flight.StreamChunk{Data: array.NewRecordBatch(preparedSchema, []arrow.Array{col}, 3)}
	close(ch)
	return preparedSchema, ch, nil
}

func startPreparedServer(t *testing.T) *SpiceClient {
	t.Helper()

	fs := flight.NewServerWithMiddleware(nil)
	if err := fs.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("error starting Flight SQL server: %v", err)
	}
	fs.RegisterFlightService(flightsql.NewFlightServer(&preparedServer{}))
	go func() { _ = fs.Serve() }()
	t.Cleanup(fs.Shutdown)

	return newAsyncTestClient(t, "grpc://"+fs.Addr().String())
}

// settledGoroutines returns the goroutine count once it has stopped falling.
func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		time.Sleep(50 * time.Millisecond)
		now := runtime.NumGoroutine()
		if now >= n && i >= 4 {
			return now
		}
		n = now
	}
	return n
}

// A query with parameters must not leave anything running once its reader is
// done, whatever the lifetime of the ctx it was given.
func TestSqlWithParamsEndsItsStreams(t *testing.T) {
	const queries = 40

	tests := []struct {
		name string
		use  func(t *testing.T, rdr array.RecordReader)
	}{
		{
			name: "when read to the end and released",
			use: func(t *testing.T, rdr array.RecordReader) {
				rows := int64(0)
				for rdr.Next() {
					rows += rdr.RecordBatch().NumRows()
				}
				if err := rdr.Err(); err != nil {
					t.Fatalf("reading results: %v", err)
				}
				if rows != 3 {
					t.Fatalf("read %d rows, want 3", rows)
				}
				rdr.Release()
			},
		},
		{
			name: "when read to the end, before it is released",
			use: func(t *testing.T, rdr array.RecordReader) {
				for rdr.Next() {
				}
				if err := rdr.Err(); err != nil {
					t.Fatalf("reading results: %v", err)
				}
				t.Cleanup(rdr.Release)
			},
		},
		{
			name: "when the last of two references is released",
			use: func(t *testing.T, rdr array.RecordReader) {
				rdr.Retain()
				rdr.Release()
				if !rdr.Next() {
					t.Fatalf("no batch while a reference was held: %v", rdr.Err())
				}
				rdr.Release()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spice := startPreparedServer(t)

			warm, err := spice.SqlWithParams(context.Background(), "SELECT n FROM t WHERE n > $1", int64(0))
			if err != nil {
				t.Fatalf("SqlWithParams: %v", err)
			}
			warm.Release()

			before := settledGoroutines()
			for i := 0; i < queries; i++ {
				rdr, err := spice.SqlWithParams(context.Background(), "SELECT n FROM t WHERE n > $1", int64(i))
				if err != nil {
					t.Fatalf("SqlWithParams: %v", err)
				}
				tt.use(t, rdr)
			}
			if grew := settledGoroutines() - before; grew >= queries/2 {
				t.Fatalf("%d queries left %d goroutines running after their readers were done", queries, grew)
			}
		})
	}
}
