package gospice

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// batchServer answers a query with batches of one Int64 column: `batches`
// of them, or batches without end when `batches` is zero. It reports on
// doGetDone how each DoGet stream ended.
type batchServer struct {
	flight.BaseFlightServer
	batches   int
	doGetDone chan error
}

func (s *batchServer) GetFlightInfo(_ context.Context, fd *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	// Init probes the server with Flight SQL commands; only a plain SQL
	// descriptor gets a stream of batches.
	if !strings.HasPrefix(string(fd.Cmd), "SELECT n FROM ") {
		return nil, status.Error(codes.Unimplemented, "not a plain SQL command")
	}
	return &flight.FlightInfo{
		FlightDescriptor: fd,
		Endpoint:         []*flight.FlightEndpoint{{Ticket: &flight.Ticket{Ticket: fd.Cmd}}},
	}, nil
}

func (s *batchServer) DoGet(_ *flight.Ticket, stream flight.FlightService_DoGetServer) error {
	schema := arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewInt64Builder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.AppendValues(make([]int64, 8192), nil)
	col := bldr.NewInt64Array()
	defer col.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{col}, 8192)
	defer rec.Release()

	w := flight.NewRecordWriter(stream, ipc.WithSchema(schema))
	var err error
	for i := 0; err == nil && stream.Context().Err() == nil && (s.batches == 0 || i < s.batches); i++ {
		err = w.Write(rec)
	}
	_ = w.Close()
	s.doGetDone <- stream.Context().Err()
	return nil
}

func startBatchServer(t *testing.T, batches int) (*batchServer, *SpiceClient) {
	t.Helper()

	srv := &batchServer{batches: batches, doGetDone: make(chan error, 1)}
	fs := flight.NewServerWithMiddleware(nil)
	if err := fs.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("error starting Flight server: %v", err)
	}
	fs.RegisterFlightService(srv)
	go func() { _ = fs.Serve() }()
	t.Cleanup(fs.Shutdown)

	return srv, newAsyncTestClient(t, "grpc://"+fs.Addr().String())
}

func TestSqlReaderEndsStream(t *testing.T) {
	t.Run("when released before the last batch", func(t *testing.T) {
		srv, spice := startBatchServer(t, 0)

		rdr, err := spice.Sql(context.Background(), "SELECT n FROM big")
		if err != nil {
			t.Fatalf("Sql: %v", err)
		}
		if !rdr.Next() {
			t.Fatalf("got no first batch: %v", rdr.Err())
		}
		rdr.Release()

		select {
		case err := <-srv.doGetDone:
			if err == nil {
				t.Fatal("the stream ended on its own, want it cancelled")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the server was still sending batches 5s after the reader was released")
		}
	})

	t.Run("only when the last reference is released", func(t *testing.T) {
		srv, spice := startBatchServer(t, 0)

		rdr, err := spice.Sql(context.Background(), "SELECT n FROM big")
		if err != nil {
			t.Fatalf("Sql: %v", err)
		}
		rdr.Retain()
		rdr.Release()
		for i := 0; i < 64; i++ {
			if !rdr.Next() {
				t.Fatalf("batch %d: the stream ended while a reference was held: %v", i, rdr.Err())
			}
		}
		rdr.Release()

		select {
		case err := <-srv.doGetDone:
			if err == nil {
				t.Fatal("the stream ended on its own, want it cancelled")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the server was still sending batches 5s after the last reference was released")
		}
	})

	t.Run("and keeps the Flight reader's own methods", func(t *testing.T) {
		srv, spice := startBatchServer(t, 2)

		rdr, err := spice.Sql(context.Background(), "SELECT n FROM small")
		if err != nil {
			t.Fatalf("Sql: %v", err)
		}
		defer rdr.Release()

		flightReader, ok := rdr.(interface {
			Read() (arrow.RecordBatch, error)
			Chunk() flight.StreamChunk
			LatestAppMetadata() []byte
			LatestFlightDescriptor() *flight.FlightDescriptor
		})
		if !ok {
			t.Fatalf("%T has lost a method of *flight.Reader", rdr)
		}

		var rows int64
		for {
			rec, err := flightReader.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			rows += rec.NumRows()
		}
		if rows != 2*8192 {
			t.Fatalf("got %d rows, want %d", rows, 2*8192)
		}
		if err := <-srv.doGetDone; err != nil {
			t.Fatalf("the server saw the stream end with %v, want a clean end", err)
		}
	})

	t.Run("without an error when read to the end", func(t *testing.T) {
		srv, spice := startBatchServer(t, 3)

		rdr, err := spice.Sql(context.Background(), "SELECT n FROM small")
		if err != nil {
			t.Fatalf("Sql: %v", err)
		}
		defer rdr.Release()

		var rows int64
		for rdr.Next() {
			rows += rdr.RecordBatch().NumRows()
		}
		if err := rdr.Err(); err != nil {
			t.Fatalf("reading to the end: %v", err)
		}
		if rows != 3*8192 {
			t.Fatalf("got %d rows, want %d", rows, 3*8192)
		}
		if err := <-srv.doGetDone; err != nil {
			t.Fatalf("the server saw the stream end with %v, want a clean end", err)
		}
	})
}
