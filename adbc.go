package gospice

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"math/big"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-adbc/go/adbc/driver/flightsql"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ADBCClient wraps ADBC database and connection for Spice.ai
type ADBCClient struct {
	db   adbc.Database
	conn adbc.Connection
	mem  memory.Allocator // Reusable memory allocator for parameter binding

	// mu guards the lease bookkeeping below.
	//
	// A connection cannot simply be closed when re-authentication replaces it:
	// other goroutines may still be executing against it, and a RecordReader
	// returned by SqlWithParams streams from it long after that call returned.
	// Closing underneath either one turns another caller's in-flight query into
	// a use-after-close. Instead a replaced connection is *retired* and closed
	// only once the last lease on it is dropped.
	mu      sync.Mutex
	leases  int
	retired bool
	closed  bool
}

// acquire records one user of the connection. Every acquire must be paired with
// exactly one release, and the lease that travels with a returned RecordReader
// is dropped when that reader is released.
func (a *ADBCClient) acquire() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.leases++
}

// release drops one lease, closing the connection if it has been retired and
// this was its last user.
func (a *ADBCClient) release() {
	a.mu.Lock()
	a.leases--
	shouldClose := a.retired && a.leases <= 0 && !a.closed
	if shouldClose {
		a.closed = true
	}
	a.mu.Unlock()

	if shouldClose {
		if err := a.closeNow(); err != nil {
			log.Printf("warning: failed to close retired ADBC connection: %v", err)
		}
	}
}

// retire marks the connection as replaced. It closes immediately when nothing
// holds a lease, and otherwise leaves the close to the last release.
func (a *ADBCClient) retire() error {
	a.mu.Lock()
	a.retired = true
	shouldClose := a.leases <= 0 && !a.closed
	if shouldClose {
		a.closed = true
	}
	a.mu.Unlock()

	if shouldClose {
		return a.closeNow()
	}
	return nil
}

// closeNow closes the connection and database. Callers must have claimed the
// close by setting closed under mu, so this runs at most once.
func (a *ADBCClient) closeNow() error {
	var errs []error
	if a.conn != nil {
		if err := a.conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if a.db != nil {
		if err := a.db.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("error closing ADBC client: %v", errs)
	}
	return nil
}

// leasedRecordReader keeps the ADBC connection a reader streams from alive for
// as long as the reader is. It mirrors the wrapped reader's own retain/release
// refcount and drops the connection lease when that count reaches zero.
//
// It also ends the query's context when the reader is done with it: at the end
// of the stream, or when the last reference is released. The Flight SQL client
// leaves the stream that sent the bound parameters open until its context ends,
// so without this every query with parameters would hold a gRPC stream for as
// long as the caller's ctx lives.
type leasedRecordReader struct {
	array.RecordReader
	client *ADBCClient
	cancel context.CancelFunc
	refs   atomic.Int64
}

func newLeasedRecordReader(rdr array.RecordReader, client *ADBCClient, cancel context.CancelFunc) *leasedRecordReader {
	r := &leasedRecordReader{RecordReader: rdr, client: client, cancel: cancel}
	r.refs.Store(1)
	return r
}

func (r *leasedRecordReader) Next() bool {
	if r.RecordReader.Next() {
		return true
	}
	r.cancel()
	return false
}

func (r *leasedRecordReader) Retain() {
	r.refs.Add(1)
	r.RecordReader.Retain()
}

func (r *leasedRecordReader) Release() {
	r.RecordReader.Release()
	if r.refs.Add(-1) == 0 {
		r.cancel()
		r.client.release()
	}
}

// adbcOptions builds the FlightSQL driver options for the current client
// configuration: endpoint URI, credentials, TLS material and user agent.
func (c *SpiceClient) adbcOptions() (map[string]string, error) {
	// Use the same transport policy as the native Flight client (Sql): TLS
	// unless the address explicitly asks for plaintext with grpc://. A bare
	// host:port used to dial plaintext here unless a substring match on the
	// address (":443", "spiceai.io") or configured TLS material said
	// otherwise, so SqlWithParams sent the API key in cleartext to an address
	// Sql reached over TLS.
	target, useTLS := flightTransport(c.flightAddress)
	uri := "grpc://" + target
	if useTLS {
		uri = "grpc+tls://" + target
	}

	// Prepare connection options
	options := map[string]string{
		adbc.OptionKeyURI: uri,
	}

	// Add authentication if available
	if c.useBearerAuth() {
		options[flightsql.OptionAuthorizationHeader] = "Bearer " + c.apiKey
	} else if c.appId != "" && c.apiKey != "" {
		options[adbc.OptionKeyUsername] = c.appId
		options[adbc.OptionKeyPassword] = c.apiKey
	}

	// Carry the same TLS material the Flight and HTTP clients use. Without it
	// SqlWithParams is the odd one out: Init and every HTTP method succeed
	// against a private-CA or mTLS runtime while this connection fails
	// verification, or connects unauthenticated, depending on the server.
	if c.tlsRootCertFile != "" {
		caPem, err := os.ReadFile(c.tlsRootCertFile)
		if err != nil {
			return nil, fmt.Errorf("error reading TLS root certificate '%s': %w", c.tlsRootCertFile, err)
		}
		options[flightsql.OptionSSLRootCerts] = string(caPem)
	}
	if c.tlsClientCertFile != "" && c.tlsClientKeyFile != "" {
		certPem, err := os.ReadFile(c.tlsClientCertFile)
		if err != nil {
			return nil, fmt.Errorf("error reading TLS client certificate '%s': %w", c.tlsClientCertFile, err)
		}
		keyPem, err := os.ReadFile(c.tlsClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("error reading TLS client key '%s': %w", c.tlsClientKeyFile, err)
		}
		options[flightsql.OptionMTLSCertChain] = string(certPem)
		options[flightsql.OptionMTLSPrivateKey] = string(keyPem)
	}

	return options, nil
}

// initADBC opens the ADBC connection. Opening handshakes with the runtime, so
// it ends when ctx does.
func (c *SpiceClient) initADBC(ctx context.Context) error {
	// Create reusable memory allocator
	mem := memory.NewGoAllocator()
	driver := flightsql.NewDriver(mem)

	options, err := c.adbcOptions()
	if err != nil {
		return err
	}

	db, err := driver.NewDatabaseWithOptions(options, grpc.WithUserAgent(c.userAgent))
	if err != nil {
		return fmt.Errorf("error creating ADBC database: %w", err)
	}

	// Create connection
	// The connection outlives this call and serves every caller, so it is
	// opened without the caller's outgoing metadata.
	conn, err := db.Open(metadata.NewOutgoingContext(ctx, metadata.MD{}))
	if err != nil {
		if closeErr := db.Close(); closeErr != nil {
			return fmt.Errorf("error opening ADBC connection: %w (failed to close database: %v)", err, closeErr)
		}
		return fmt.Errorf("error opening ADBC connection: %w", err)
	}

	c.adbcClient = &ADBCClient{
		db:   db,
		conn: conn,
		mem:  mem,
	}

	return nil
}

// closeADBC retires the ADBC connection and database.
//
// The connection closes as soon as nothing is using it: immediately when no
// query is in flight and no returned RecordReader is still streaming from it,
// and otherwise when the last of those releases its lease.
func (c *SpiceClient) closeADBC() error {
	c.adbcMu.Lock()
	client := c.adbcClient
	c.adbcClient = nil
	c.adbcMu.Unlock()

	if client == nil {
		return nil
	}
	return client.retire()
}

// SqlWithParams executes a parameterized SQL query against Spice.ai and returns an Apache Arrow RecordReader
// This is the recommended method for querying with parameters to prevent SQL injection
// Parameters should use positional placeholders (e.g., $1, $2) in the SQL query
//
// Parameters can be:
//   - Simple Go values (int, string, bool, time.Time, time.Duration, etc.) - type will be inferred
//   - Pointers, database/sql null types (sql.NullInt64, sql.Null[T], ...) and other driver.Valuers,
//     and named types over a basic kind (type VendorID int64); a nil pointer or invalid
//     sql.Null* binds as a NULL typed like its value
//   - Param structs with explicit type annotation using NewTypedParam() or helper functions
//   - Arrow decimal128.Num / decimal256.Num (default precision/scale 38,10 and 76,10)
//   - Arrow types (arrow.Date32, arrow.Timestamp, etc.)
//
// Example:
//
//	reader, err := client.SqlWithParams(ctx, "SELECT * FROM table WHERE id = $1 AND name = $2", 123, "test")
//	reader, err := client.SqlWithParams(ctx, "SELECT * FROM table WHERE ts >= $1", time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC))
//	reader, err := client.SqlWithParams(ctx, "SELECT * FROM table WHERE ts = $1", TimestampParam(ts, arrow.Microsecond, "UTC"))
func (c *SpiceClient) SqlWithParams(ctx context.Context, sql string, params ...any) (array.RecordReader, error) {
	// Take a lease on the ADBC connection so a concurrent re-authentication can
	// replace it without closing it underneath this query.
	used, err := c.acquireADBC(ctx)
	if errors.Is(err, errClientClosed) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("ADBC client is not initialized and failed to initialize: %w", err)
	}

	rdr, cancel, err := c.execADBCWithBackoff(ctx, used, sql, params...)
	// A Bearer key is sent as-is on every call, so reopening the connection
	// would only resend the same rejected key: return its failure directly.
	if err != nil && isADBCAuthError(err) && !c.useBearerAuth() {
		// The ADBC connection authenticates only once, when it is opened: a
		// Basic-auth handshake yields a server-side session token that is then
		// reused for every prepared statement on that connection. That session
		// can be invalidated server-side (e.g. expired after a period of
		// inactivity), after which the cached token is rejected on every
		// subsequent request and the connection cannot recover on its own.
		// Re-open the connection to perform a fresh handshake, then retry once.
		fresh, reinitErr := c.reinitADBC(ctx, used)
		// Done with the stale connection either way; it closes once every other
		// user has also released it.
		used.release()
		if reinitErr != nil {
			return nil, fmt.Errorf("ADBC re-authentication failed: %w (original error: %v)", reinitErr, err)
		}
		// reinitADBC hands back a connection with a lease already taken for us.
		used = fresh
		rdr, cancel, err = c.execADBCWithBackoff(ctx, used, sql, params...)
	}
	if err != nil {
		used.release()
		return nil, err
	}

	// The reader goes on streaming from the connection after this returns, so
	// the lease travels with it and is dropped when it is released.
	return newLeasedRecordReader(rdr, used, cancel), nil
}

// acquireADBC returns the current ADBC connection with a lease taken on it,
// lazily initializing it if necessary. The read, initialization and acquire run
// under adbcMu, so the returned connection cannot be retired and closed between
// being observed here and being used by the caller. The caller must release it.
func (c *SpiceClient) acquireADBC(ctx context.Context) (*ADBCClient, error) {
	c.adbcMu.Lock()
	defer c.adbcMu.Unlock()

	if c.closed.Load() {
		return nil, errClientClosed
	}
	if c.adbcClient == nil {
		if err := c.initADBC(ctx); err != nil {
			return nil, err
		}
	}
	c.adbcClient.acquire()
	return c.adbcClient, nil
}

// execADBCWithBackoff runs a parameterized ADBC query, retrying transient
// (e.g. Unavailable / Internal) failures with the client's backoff policy.
// Authentication failures are returned as-is (not retried here) so the caller
// can re-establish the connection before retrying.
//
// The caller must call the returned cancel once it is done with the reader.
func (c *SpiceClient) execADBCWithBackoff(ctx context.Context, client *ADBCClient, sql string, params ...any) (array.RecordReader, context.CancelFunc, error) {
	var rdr array.RecordReader
	var cancel context.CancelFunc
	err := c.withRetries(ctx, func() error {
		var err error
		rdr, cancel, err = c.queryADBCWithParams(ctx, client, sql, params...)
		if err != nil {
			code, ok := adbcGRPCCode(err)
			if ok {
				switch code {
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
		return nil, nil, err
	}

	return rdr, cancel, nil
}

// adbcGRPCCode returns the gRPC code behind err. The Flight SQL ADBC driver
// reports a failed RPC as an adbc.Error that carries the gRPC code in
// VendorCode, which status.FromError does not see.
func adbcGRPCCode(err error) (codes.Code, bool) {
	var adbcErr adbc.Error
	if errors.As(err, &adbcErr) {
		return codes.Code(adbcErr.VendorCode), true
	}
	var adbcErrPtr *adbc.Error
	if errors.As(err, &adbcErrPtr) && adbcErrPtr != nil {
		return codes.Code(adbcErrPtr.VendorCode), true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// isADBCAuthError reports whether err indicates the ADBC connection's
// credentials/session were rejected by the server (as opposed to a transient
// or query error). Such failures are not recoverable on the existing
// connection and require re-opening it to perform a fresh handshake.
func isADBCAuthError(err error) bool {
	if err == nil {
		return false
	}
	// Match both the value and pointer forms of adbc.Error, since the driver
	// or wrapping layers may return either.
	var adbcErr adbc.Error
	if errors.As(err, &adbcErr) && isADBCAuthStatus(adbcErr.Code) {
		return true
	}
	var adbcErrPtr *adbc.Error
	if errors.As(err, &adbcErrPtr) && adbcErrPtr != nil && isADBCAuthStatus(adbcErrPtr.Code) {
		return true
	}
	// Fall back to matching the message in case the typed error is not
	// propagated through the wrapping chain.
	msg := err.Error()
	return strings.Contains(msg, "Unauthenticated") || strings.Contains(msg, "Invalid credentials")
}

// isADBCAuthStatus reports whether an ADBC status code indicates the server
// rejected the connection's credentials or session.
//
// StatusUnauthorized is deliberately excluded: it means the credential is
// recognised but is not permitted to perform the operation, which a fresh
// handshake with the same credential cannot fix. Reconnecting on it would churn
// the connection and retire it out from under concurrent queries, only to fail
// the retry with the same error.
func isADBCAuthStatus(code adbc.Status) bool {
	return code == adbc.StatusUnauthenticated
}

// reinitADBC re-opens the ADBC connection so that the next query performs a
// fresh authentication handshake, returning the connection to use for the retry
// with a lease already taken for the caller. The stale argument is the
// connection the caller observed failing; if another goroutine has already
// replaced it with a live one, that connection is reused so the connection is
// only re-opened once.
//
// The stale connection is retired rather than closed: other goroutines may
// still be executing against it, and readers already returned to callers go on
// streaming from it. It closes once the last of them releases its lease.
func (c *SpiceClient) reinitADBC(ctx context.Context, stale *ADBCClient) (*ADBCClient, error) {
	c.adbcMu.Lock()
	defer c.adbcMu.Unlock()

	if c.closed.Load() {
		return nil, errClientClosed
	}
	// Another caller may have already re-opened the connection we observed as
	// stale; if so, reuse theirs rather than churning the connection again.
	if c.adbcClient != stale && c.adbcClient != nil {
		c.adbcClient.acquire()
		return c.adbcClient, nil
	}

	if stale != nil {
		if retireErr := stale.retire(); retireErr != nil {
			log.Printf("warning: failed to close stale ADBC connection during re-authentication: %v", retireErr)
		}
	}
	c.adbcClient = nil
	if err := c.initADBC(ctx); err != nil {
		return nil, err
	}
	c.adbcClient.acquire()
	return c.adbcClient, nil
}

// queryADBCWithParams executes a parameterized query using ADBC with prepare/execute pattern.
//
// Every stream the query opens runs under a context of its own, which the
// returned cancel ends; it has already ended when an error is returned.
func (c *SpiceClient) queryADBCWithParams(ctx context.Context, client *ADBCClient, sql string, params ...any) (_ array.RecordReader, _ context.CancelFunc, err error) {
	if client == nil || client.conn == nil {
		return nil, nil, fmt.Errorf("ADBC connection is not initialized")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()

	// Create a prepared statement
	stmt, err := client.conn.NewStatement()
	if err != nil {
		return nil, nil, fmt.Errorf("error creating statement: %w", err)
	}
	defer func() {
		if closeErr := stmt.Close(); closeErr != nil {
			// Log error but don't fail the function since we're in a defer
			log.Printf("warning: failed to close ADBC statement: %v", closeErr)
		}
	}()

	// Set the query
	if err := stmt.SetSqlQuery(sql); err != nil {
		return nil, nil, fmt.Errorf("error setting SQL query: %w", err)
	}

	// Always call Prepare() for ADBC connections
	if err := stmt.Prepare(ctx); err != nil {
		return nil, nil, fmt.Errorf("error preparing statement: %w", err)
	}

	// Bind parameters if provided
	if len(params) > 0 {
		if err := c.bindParameters(client, stmt, params...); err != nil {
			return nil, nil, fmt.Errorf("error binding parameters: %w", err)
		}
	}

	// Execute the query
	rdr, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("error executing query: %w", err)
	}

	return rdr, cancel, nil
}

// bindParameters binds parameters to an ADBC statement
func (c *SpiceClient) bindParameters(client *ADBCClient, stmt adbc.Statement, params ...any) error {
	if len(params) == 0 {
		return nil
	}

	// Extract values and types from parameters
	values := make([]any, len(params))
	types := make([]arrow.DataType, len(params))

	for i, param := range params {
		value, explicitType := param, arrow.DataType(nil)
		// Check if this is a Param struct with explicit type
		if p, ok := param.(Param); ok {
			value, explicitType = p.Value, p.Type
		}

		value, nullType, err := normalizeParamValue(value)
		var untypedNull *untypedNullError
		if err != nil && explicitType != nil && errors.As(err, &untypedNull) {
			// A NULL whose Go type has no Arrow equivalent; the explicit type covers it.
			value, err = nil, nil
		}
		if err != nil {
			return fmt.Errorf("error reading parameter %d: %w", i, err)
		}
		values[i] = value

		switch {
		case explicitType != nil:
			if err := checkParamType(explicitType); err != nil {
				return fmt.Errorf("error checking type of parameter %d: %w", i, err)
			}
			types[i] = explicitType
		case value == nil && nullType != nil:
			types[i] = nullType
		default:
			dataType, err := inferArrowType(value)
			if err != nil {
				return fmt.Errorf("error inferring type for parameter %d: %w", i, err)
			}
			types[i] = dataType
		}
	}

	// Build Arrow schema and record for parameters.
	// Parameter columns must be nullable: a typed NULL (nil *int64,
	// sql.NullInt64{}, ...) is stored as a null slot, and FlightSQL rejects an
	// IPC RecordBatch whose schema marks the column non-nullable.
	fields := make([]arrow.Field, len(params))
	for i := range params {
		fields[i] = arrow.Field{
			Name:     fmt.Sprintf("$%d", i+1),
			Type:     types[i],
			Nullable: true,
		}
	}

	schema := arrow.NewSchema(fields, nil)

	// Create a record builder using the reusable allocator
	bldr := array.NewRecordBuilder(client.mem, schema)
	defer bldr.Release()

	// Add values to the builders
	for i, value := range values {
		if err := appendValueToBuilder(bldr.Field(i), value); err != nil {
			return fmt.Errorf("error appending parameter %d: %w", i, err)
		}
	}

	// Build the record
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	// Bind the record to the statement
	if err := stmt.Bind(context.Background(), rec); err != nil {
		return fmt.Errorf("error binding record: %w", err)
	}

	return nil
}

// checkParamType refuses an explicit parameter type Arrow does not define. The
// runtime cannot decode one, and the query would fail with a stream reset or a
// decoding error that does not name the parameter.
func checkParamType(dataType arrow.DataType) error {
	switch t := dataType.(type) {
	case *arrow.Time32Type:
		if t.Unit != arrow.Second && t.Unit != arrow.Millisecond {
			return fmt.Errorf("a Time32 parameter holds seconds or milliseconds, not %s: use Time64Param for microseconds or nanoseconds", timeUnitName(t.Unit))
		}
	case *arrow.Time64Type:
		if t.Unit != arrow.Microsecond && t.Unit != arrow.Nanosecond {
			return fmt.Errorf("a Time64 parameter holds microseconds or nanoseconds, not %s: use Time32Param for seconds or milliseconds", timeUnitName(t.Unit))
		}
	case *arrow.TimestampType:
		return checkTimeUnit("Timestamp", t.Unit)
	case *arrow.DurationType:
		return checkTimeUnit("Duration", t.Unit)
	case *arrow.Decimal128Type:
		return checkDecimalType("Decimal128", t.Precision, t.Scale, 38)
	case *arrow.Decimal256Type:
		return checkDecimalType("Decimal256", t.Precision, t.Scale, 76)
	}
	return nil
}

func checkTimeUnit(typeName string, unit arrow.TimeUnit) error {
	if unit < arrow.Second || unit > arrow.Nanosecond {
		return fmt.Errorf("a %s parameter has no time unit %d: use arrow.Second, arrow.Millisecond, arrow.Microsecond or arrow.Nanosecond", typeName, int(unit))
	}
	return nil
}

func checkDecimalType(typeName string, precision, scale, maxPrecision int32) error {
	if precision < 1 || precision > maxPrecision {
		return fmt.Errorf("a %s parameter has a precision of 1 to %d, not %d", typeName, maxPrecision, precision)
	}
	if scale > precision {
		return fmt.Errorf("a %s parameter cannot have a scale (%d) greater than its precision (%d)", typeName, scale, precision)
	}
	return nil
}

func timeUnitName(unit arrow.TimeUnit) string {
	switch unit {
	case arrow.Second:
		return "seconds"
	case arrow.Millisecond:
		return "milliseconds"
	case arrow.Microsecond:
		return "microseconds"
	case arrow.Nanosecond:
		return "nanoseconds"
	default:
		return fmt.Sprintf("time unit %d", int(unit))
	}
}

// inferArrowType infers the Arrow data type from a Go value
func inferArrowType(val any) (arrow.DataType, error) {
	switch v := val.(type) {
	// Integer types
	case int8:
		return arrow.PrimitiveTypes.Int8, nil
	case int16:
		return arrow.PrimitiveTypes.Int16, nil
	case int32:
		return arrow.PrimitiveTypes.Int32, nil
	case int64:
		return arrow.PrimitiveTypes.Int64, nil
	case int:
		// int is platform-dependent, use int64 for safety
		return arrow.PrimitiveTypes.Int64, nil
	case uint8:
		return arrow.PrimitiveTypes.Uint8, nil
	case uint16:
		return arrow.PrimitiveTypes.Uint16, nil
	case uint32:
		return arrow.PrimitiveTypes.Uint32, nil
	case uint64:
		return arrow.PrimitiveTypes.Uint64, nil
	case uint:
		// uint is platform-dependent, use uint64 for safety
		return arrow.PrimitiveTypes.Uint64, nil

	// Floating point types
	case float32:
		return arrow.PrimitiveTypes.Float32, nil
	case float64:
		return arrow.PrimitiveTypes.Float64, nil

	// String and binary types
	case string:
		return arrow.BinaryTypes.String, nil
	case bool:
		return arrow.FixedWidthTypes.Boolean, nil
	case []byte:
		return arrow.BinaryTypes.Binary, nil

	// Temporal types
	case arrow.Date32:
		return arrow.PrimitiveTypes.Date32, nil
	case arrow.Date64:
		return arrow.PrimitiveTypes.Date64, nil
	case arrow.Time32:
		// Default to milliseconds if not specified
		return arrow.FixedWidthTypes.Time32ms, nil
	case arrow.Time64:
		// Default to microseconds if not specified
		return arrow.FixedWidthTypes.Time64us, nil
	case arrow.Timestamp:
		// Default to microseconds with UTC if not specified
		return arrow.FixedWidthTypes.Timestamp_us, nil
	case arrow.Duration:
		// Default to microseconds if not specified
		return arrow.FixedWidthTypes.Duration_us, nil
	case time.Time:
		// Nanoseconds keep the full precision of a time.Time.
		return arrow.FixedWidthTypes.Timestamp_ns, nil
	case time.Duration:
		return arrow.FixedWidthTypes.Duration_ns, nil

	// Interval types
	case arrow.MonthInterval:
		return arrow.FixedWidthTypes.MonthInterval, nil
	case arrow.DayTimeInterval:
		return arrow.FixedWidthTypes.DayTimeInterval, nil
	case arrow.MonthDayNanoInterval:
		return arrow.FixedWidthTypes.MonthDayNanoInterval, nil

	// Decimal types. [16]byte / [32]byte are the Arrow-native little-endian
	// two's-complement coefficient; prefer decimal128.Num / decimal256.Num.
	case decimal128.Num:
		return &arrow.Decimal128Type{Precision: 38, Scale: 10}, nil
	case decimal256.Num:
		return &arrow.Decimal256Type{Precision: 76, Scale: 10}, nil
	case [16]byte:
		return &arrow.Decimal128Type{Precision: 38, Scale: 10}, nil
	case [32]byte:
		return &arrow.Decimal256Type{Precision: 76, Scale: 10}, nil

	case nil:
		return arrow.Null, nil
	default:
		return nil, fmt.Errorf("unsupported parameter type: %T (use NewTypedParam for explicit type control)", v)
	}
}

// timestampRanges bounds the instants a timestamp of each unit can hold. Every
// time.Time a caller can build fits a timestamp in seconds.
var timestampRanges = map[arrow.TimeUnit]struct {
	name     string
	min, max time.Time
}{
	arrow.Millisecond: {"millisecond", time.UnixMilli(math.MinInt64).UTC(), time.UnixMilli(math.MaxInt64).UTC()},
	arrow.Microsecond: {"microsecond", time.UnixMicro(math.MinInt64).UTC(), time.UnixMicro(math.MaxInt64).UTC()},
	arrow.Nanosecond:  {"nanosecond", time.Unix(0, math.MinInt64).UTC(), time.Unix(0, math.MaxInt64).UTC()},
}

// checkDecimalDigits refuses a coefficient with more digits than the decimal
// type's precision. The runtime reads one back as a different number.
func checkDecimalDigits(typeName string, coefficient *big.Int, precision int32) error {
	digits := len(new(big.Int).Abs(coefficient).String())
	if digits <= int(precision) {
		return nil
	}
	return fmt.Errorf("cannot convert a coefficient of %d digits to a %s of precision %d", digits, typeName, precision)
}

// checkTimeOfDay refuses a Time32 or Time64 count outside the day: Arrow allows
// 0 (inclusive) to 24 hours (exclusive), and the runtime compares any other
// count as if it were a time of day.
func checkTimeOfDay(count int64, unit arrow.TimeUnit) error {
	day := int64(24 * time.Hour / unit.Multiplier())
	if count >= 0 && count < day {
		return nil
	}
	return fmt.Errorf("cannot convert %d to a time of day in %s: outside 0 to %d", count, timeUnitName(unit), day-1)
}

// checkUTF8 refuses a string that is not valid UTF-8. The runtime cannot
// decode one, and the query would fail with an Internal error that does not
// name the parameter, after every retry.
func checkUTF8(v string) error {
	if utf8.ValidString(v) {
		return nil
	}
	return errors.New("cannot convert a string that is not valid UTF-8 to a string parameter: use BinaryParam for bytes")
}

// appendValueToBuilder appends a value to an Arrow array builder
func appendValueToBuilder(builder array.Builder, val any) error {
	if val == nil {
		builder.AppendNull()
		return nil
	}

	switch b := builder.(type) {
	// Integer builders
	case *array.Int8Builder:
		if v, ok := val.(int8); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to int8", val)
		}
	case *array.Int16Builder:
		if v, ok := val.(int16); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to int16", val)
		}
	case *array.Int32Builder:
		if v, ok := val.(int32); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to int32", val)
		}
	case *array.Int64Builder:
		switch v := val.(type) {
		case int64:
			b.Append(v)
		case int:
			b.Append(int64(v))
		default:
			return fmt.Errorf("cannot convert %T to int64", val)
		}
	case *array.Uint8Builder:
		if v, ok := val.(uint8); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to uint8", val)
		}
	case *array.Uint16Builder:
		if v, ok := val.(uint16); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to uint16", val)
		}
	case *array.Uint32Builder:
		if v, ok := val.(uint32); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to uint32", val)
		}
	case *array.Uint64Builder:
		switch v := val.(type) {
		case uint64:
			b.Append(v)
		case uint:
			b.Append(uint64(v))
		default:
			return fmt.Errorf("cannot convert %T to uint64", val)
		}

	// Floating point builders
	case *array.Float16Builder:
		switch v := val.(type) {
		case uint16:
			b.Append(float16.FromBits(v))
		case float16.Num:
			b.Append(v)
		default:
			return fmt.Errorf("cannot convert %T to float16", val)
		}
	case *array.Float32Builder:
		if v, ok := val.(float32); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to float32", val)
		}
	case *array.Float64Builder:
		if v, ok := val.(float64); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to float64", val)
		}

	// String and binary builders
	case *array.StringBuilder:
		if v, ok := val.(string); ok {
			if err := checkUTF8(v); err != nil {
				return err
			}
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to string", val)
		}
	case *array.LargeStringBuilder:
		if v, ok := val.(string); ok {
			if err := checkUTF8(v); err != nil {
				return err
			}
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to large string", val)
		}
	case *array.BooleanBuilder:
		if v, ok := val.(bool); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to bool", val)
		}
	case *array.BinaryBuilder:
		if v, ok := val.([]byte); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to []byte", val)
		}
	case *array.FixedSizeBinaryBuilder:
		if v, ok := val.([]byte); ok {
			if width := b.Type().(*arrow.FixedSizeBinaryType).ByteWidth; len(v) != width {
				return fmt.Errorf("cannot convert %d bytes to fixed size binary of width %d", len(v), width)
			}
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to fixed size binary", val)
		}

	// Temporal builders
	case *array.Date32Builder:
		if v, ok := val.(arrow.Date32); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.Date32", val)
		}
	case *array.Date64Builder:
		if v, ok := val.(arrow.Date64); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.Date64", val)
		}
	case *array.Time32Builder:
		if v, ok := val.(arrow.Time32); ok {
			if err := checkTimeOfDay(int64(v), b.Type().(*arrow.Time32Type).Unit); err != nil {
				return err
			}
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.Time32", val)
		}
	case *array.Time64Builder:
		if v, ok := val.(arrow.Time64); ok {
			if err := checkTimeOfDay(int64(v), b.Type().(*arrow.Time64Type).Unit); err != nil {
				return err
			}
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.Time64", val)
		}
	case *array.TimestampBuilder:
		switch v := val.(type) {
		case arrow.Timestamp:
			b.Append(v)
		case time.Time:
			if r, ok := timestampRanges[b.Type().(*arrow.TimestampType).Unit]; ok && (v.Before(r.min) || v.After(r.max)) {
				return fmt.Errorf("cannot convert %s to a %s timestamp: outside %s to %s",
					v.Format(time.RFC3339Nano), r.name, r.min.Format(time.RFC3339Nano), r.max.Format(time.RFC3339Nano))
			}
			b.AppendTime(v)
		default:
			return fmt.Errorf("cannot convert %T to arrow.Timestamp", val)
		}
	case *array.DurationBuilder:
		switch v := val.(type) {
		case arrow.Duration:
			b.Append(v)
		case time.Duration:
			b.Append(arrow.Duration(v / b.Type().(*arrow.DurationType).Unit.Multiplier()))
		default:
			return fmt.Errorf("cannot convert %T to arrow.Duration", val)
		}

	// Interval builders
	case *array.MonthIntervalBuilder:
		if v, ok := val.(arrow.MonthInterval); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.MonthInterval", val)
		}
	case *array.DayTimeIntervalBuilder:
		if v, ok := val.(arrow.DayTimeInterval); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.DayTimeInterval", val)
		}
	case *array.MonthDayNanoIntervalBuilder:
		if v, ok := val.(arrow.MonthDayNanoInterval); ok {
			b.Append(v)
		} else {
			return fmt.Errorf("cannot convert %T to arrow.MonthDayNanoInterval", val)
		}

	// Decimal builders. Byte arrays use Arrow-native little-endian layout.
	case *array.Decimal128Builder:
		var num decimal128.Num
		switch v := val.(type) {
		case decimal128.Num:
			num = v
		case [16]byte:
			num = decimal128FromLE(v)
		default:
			return fmt.Errorf("cannot convert %T to decimal128", val)
		}
		precision := b.Type().(*arrow.Decimal128Type).Precision
		if err := checkDecimalDigits("decimal128", num.BigInt(), precision); err != nil {
			return err
		}
		b.Append(num)
	case *array.Decimal256Builder:
		var num decimal256.Num
		switch v := val.(type) {
		case decimal256.Num:
			num = v
		case [32]byte:
			num = decimal256FromLE(v)
		default:
			return fmt.Errorf("cannot convert %T to decimal256", val)
		}
		precision := b.Type().(*arrow.Decimal256Type).Precision
		if err := checkDecimalDigits("decimal256", num.BigInt(), precision); err != nil {
			return err
		}
		b.Append(num)

	default:
		return fmt.Errorf("unsupported builder type: %T", builder)
	}

	return nil
}

// decimal128FromLE decodes a 128-bit coefficient from Arrow-native little-endian
// two's complement: bytes [0:8] are the least-significant 64 bits.
func decimal128FromLE(v [16]byte) decimal128.Num {
	return decimal128.New(
		int64(binary.LittleEndian.Uint64(v[8:16])),
		binary.LittleEndian.Uint64(v[0:8]),
	)
}

// decimal256FromLE decodes a 256-bit coefficient from Arrow-native little-endian
// two's complement: four little-endian 64-bit words, least-significant first.
// decimal256.New takes the most-significant word first.
func decimal256FromLE(v [32]byte) decimal256.Num {
	return decimal256.New(
		binary.LittleEndian.Uint64(v[24:32]),
		binary.LittleEndian.Uint64(v[16:24]),
		binary.LittleEndian.Uint64(v[8:16]),
		binary.LittleEndian.Uint64(v[0:8]),
	)
}
