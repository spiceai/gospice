package gospice

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sql executes a SQL query against Spice.ai and returns an Apache Arrow RecordReader
// For more information on Apache Arrow RecordReader visit https://godoc.org/github.com/apache/arrow/go/arrow/array#RecordReader
func (c *SpiceClient) Sql(ctx context.Context, sql string) (array.RecordReader, error) {
	if c.closed.Load() {
		return nil, errClientClosed
	}
	var rdr array.RecordReader
	err := c.withRetries(ctx, func() error {
		err := c.withSession(ctx, func(ctx context.Context) error {
			var err error
			rdr, err = queryInternal(ctx, c.flightClient, sql)
			return err
		})
		if err != nil {
			st, ok := status.FromError(err)
			if ok {
				switch st.Code() {
				case codes.Unavailable, codes.Unknown, codes.DeadlineExceeded, codes.Aborted, codes.Internal:
					return err
				}
				if strings.Contains(err.Error(), "malformed header: missing HTTP content-type") {
					return err
				}
				if err.Error() == "rpc error: code = Unknown desc = " {
					return err
				}
			}
			return backoff.Permanent(err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return rdr, nil
}

// queryInternal runs sql over client. ctx must already carry the Flight session
// (see withSession).
func queryInternal(ctx context.Context, client flight.Client, sql string) (array.RecordReader, error) {
	if client == nil {
		return nil, fmt.Errorf("flight client is not initialized")
	}
	queryCtx, cancel := context.WithCancel(ctx)
	rdr, err := doGet(queryCtx, client, sql)
	if err != nil {
		cancel()
		return nil, err
	}
	return newStreamRecordReader(rdr, cancel), nil
}

func doGet(queryCtx context.Context, client flight.Client, sql string) (*flight.Reader, error) {
	fd := &flight.FlightDescriptor{
		Type: flight.DescriptorCMD,
		Cmd:  []byte(sql),
	}

	info, err := client.GetFlightInfo(queryCtx, fd)
	if err != nil {
		return nil, err
	}

	// A well-behaved server always returns at least one endpoint to read results
	// from. Check rather than index blindly, so a server that doesn't surfaces as
	// an error instead of panicking in the caller's process.
	if len(info.Endpoint) == 0 {
		return nil, fmt.Errorf("query returned no Flight endpoint to read results from")
	}

	stream, err := client.DoGet(queryCtx, info.Endpoint[0].Ticket)
	if err != nil {
		return nil, err
	}

	rdr, err := flight.NewRecordReader(stream)
	if err != nil {
		// Ensure stream is closed if reader creation fails
		if closeErr := stream.CloseSend(); closeErr != nil {
			return nil, fmt.Errorf("error creating record reader: %w (failed to close stream: %v)", err, closeErr)
		}
		return nil, err
	}

	return rdr, nil
}

// streamRecordReader ends the DoGet stream a reader reads from when the reader
// is done with it: at the end of the stream, or when the last reference is
// released. gRPC frees a client stream only when it is read to its end or its
// context is cancelled, so a caller that stops reading early would otherwise
// leave the stream, and the query behind it, open for as long as ctx lives.
//
// It embeds the Flight reader, so the methods that reader has beyond
// array.RecordReader (Read, Chunk, LatestAppMetadata, LatestFlightDescriptor)
// stay reachable through an interface assertion.
type streamRecordReader struct {
	*flight.Reader
	cancel context.CancelFunc
	refs   atomic.Int64
}

func newStreamRecordReader(rdr *flight.Reader, cancel context.CancelFunc) *streamRecordReader {
	r := &streamRecordReader{Reader: rdr, cancel: cancel}
	r.refs.Store(1)
	return r
}

func (r *streamRecordReader) Next() bool {
	if r.Reader.Next() {
		return true
	}
	r.cancel()
	return false
}

func (r *streamRecordReader) Read() (arrow.RecordBatch, error) {
	rec, err := r.Reader.Read()
	if err != nil {
		r.cancel()
	}
	return rec, err
}

func (r *streamRecordReader) Retain() {
	r.refs.Add(1)
	r.Reader.Retain()
}

func (r *streamRecordReader) Release() {
	r.Reader.Release()
	if r.refs.Add(-1) == 0 {
		r.cancel()
	}
}
