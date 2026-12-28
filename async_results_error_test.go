package gospice

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAsyncQueryResultsEmptyReportsChunkErrors(t *testing.T) {
	for _, code := range []codes.Code{
		codes.Unavailable,
		codes.Internal,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.FailedPrecondition,
	} {
		t.Run(code.String(), func(t *testing.T) {
			srv := newAsyncTestServer()
			srv.on(actionSubmitAsyncQuery, func(body []byte) ([]byte, error) {
				return []byte(`{"query_id":"q-5","status":"PENDING"}`), nil
			})
			srv.on(actionGetAsyncQueryStatus, func(body []byte) ([]byte, error) {
				return []byte(`{"query_id":"q-5","status":"SUCCEEDED","result":{"total_row_count":0,"total_chunk_count":0}}`), nil
			})
			srv.on(actionGetAsyncQueryResult, func(body []byte) ([]byte, error) {
				return nil, status.Error(code, "the result could not be read")
			})

			spice := newAsyncTestClient(t, startAsyncTestServer(t, srv))
			spice.SetMaxRetries(0)

			q, err := spice.Query(context.Background(), "SELECT 1 WHERE false")
			if err != nil {
				t.Fatalf("error submitting async query: %v", err)
			}

			reader, err := q.Results(context.Background())
			if err == nil {
				reader.Release()
				t.Fatalf("Results() returned an empty reader and no error when the result fetch failed with %s", code)
			}
			if got := status.Code(err); got != code {
				t.Errorf("Results() error code = %s, want %s (error: %v)", got, code, err)
			}
		})
	}
}

func TestAsyncQueryResultsEmptyReportsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := newAsyncTestServer()
	srv.on(actionSubmitAsyncQuery, func(body []byte) ([]byte, error) {
		return []byte(`{"query_id":"q-6","status":"PENDING"}`), nil
	})
	srv.on(actionGetAsyncQueryStatus, func(body []byte) ([]byte, error) {
		return []byte(`{"query_id":"q-6","status":"SUCCEEDED","result":{"total_row_count":0,"total_chunk_count":0}}`), nil
	})
	srv.on(actionGetAsyncQueryResult, func(body []byte) ([]byte, error) {
		cancel()
		<-ctx.Done()
		return nil, status.Error(codes.NotFound, "no chunks for an empty result")
	})

	spice := newAsyncTestClient(t, startAsyncTestServer(t, srv))
	spice.SetMaxRetries(0)

	q, err := spice.Query(context.Background(), "SELECT 1 WHERE false")
	if err != nil {
		t.Fatalf("error submitting async query: %v", err)
	}

	reader, err := q.Results(ctx)
	if err == nil {
		reader.Release()
		t.Fatal("Results() returned an empty reader and no error after its context was cancelled")
	}
	if got := status.Code(err); got != codes.Canceled {
		t.Errorf("Results() error code = %s, want %s (error: %v)", got, codes.Canceled, err)
	}
}
