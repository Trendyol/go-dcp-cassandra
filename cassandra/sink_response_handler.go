package cassandra

// SinkResponseHandlerInitContext supplies the active Cassandra session and keyspace
// when initializing an optional SinkResponseHandlerInitializer.
type SinkResponseHandlerInitContext struct {
	Session  Session
	Keyspace string
}

// SinkResponseHandlerContext describes the result of a single Cassandra write or CQL batch.
type SinkResponseHandlerContext struct {
	Model     Model
	Table     string
	Operation OperationType
	Err       error
}

// SinkResponseHandler receives per-write outcomes after Cassandra execution.
// When configured, non-retryable or retry-exhausted write errors are routed to OnError
// instead of immediately failing the batch; panic inside OnError to abort without acking.
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
}

// SinkResponseHandlerInitializer is an optional hook called once after the Cassandra session is ready.
type SinkResponseHandlerInitializer interface {
	OnInit(ctx *SinkResponseHandlerInitContext)
}

// SinkResponseHandlerCloser is an optional hook called when the Bulk processor closes.
type SinkResponseHandlerCloser interface {
	Close()
}
