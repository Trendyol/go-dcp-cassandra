package cassandra

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

type recordedOp struct {
	stmt   string
	values []any
	isBat  bool
	batTS  int64
	batTyp BatchType
}

type recordingSession struct {
	mu      sync.Mutex
	ops     []recordedOp
	execFn  func(ctx context.Context, stmt string, values []any) error
	batchFn func(ctx context.Context, bt BatchType, ts int64, stmts []string) error
	closed  atomic.Bool
}

func (s *recordingSession) Query(stmt string, values ...any) Query {
	return s.PreparedQuery(stmt, values...)
}

func (s *recordingSession) PreparedQuery(stmt string, values ...any) Query {
	return &recordingQuery{s: s, stmt: stmt, values: values}
}

func (s *recordingSession) NewBatch(bt BatchType) Batch {
	return &recordingBatch{s: s, bt: bt}
}

func (s *recordingSession) Close() {
	s.closed.Store(true)
}

type recordingQuery struct {
	s      *recordingSession
	stmt   string
	values []any
}

func (q *recordingQuery) Exec() error {
	return q.ExecContext(context.Background())
}

func (q *recordingQuery) ExecContext(ctx context.Context) error {
	if q.s.execFn != nil {
		if err := q.s.execFn(ctx, q.stmt, q.values); err != nil {
			return err
		}
	}
	q.s.mu.Lock()
	q.s.ops = append(q.s.ops, recordedOp{stmt: q.stmt, values: append([]any(nil), q.values...)})
	q.s.mu.Unlock()
	return nil
}

type recordingBatch struct {
	s     *recordingSession
	bt    BatchType
	ts    int64
	stmts []string
}

func (b *recordingBatch) Query(stmt string, _ ...any) { b.stmts = append(b.stmts, stmt) }
func (b *recordingBatch) WithTimestamp(ts int64)      { b.ts = ts }
func (b *recordingBatch) Size() int                   { return len(b.stmts) }
func (b *recordingBatch) ExecuteBatch() error         { return b.ExecuteBatchContext(context.Background()) }

func (b *recordingBatch) ExecuteBatchContext(ctx context.Context) error {
	if b.s.batchFn != nil {
		if err := b.s.batchFn(ctx, b.bt, b.ts, b.stmts); err != nil {
			return err
		}
	}
	b.s.mu.Lock()
	b.s.ops = append(b.s.ops, recordedOp{
		stmt:   strings.Join(b.stmts, "; "),
		isBat:  true,
		batTS:  b.ts,
		batTyp: b.bt,
	})
	b.s.mu.Unlock()
	return nil
}

func testBulkCfg(concurrentReq int) *config.Connector {
	cfg := &config.Connector{
		Cassandra: config.Cassandra{
			Hosts:               []string{"127.0.0.1:9042"},
			Keyspace:            "ks",
			ConcurrentRequest:   concurrentReq,
			MaxInFlightRequests: 16,
			BatchSizeLimit:      100,
			BatchByteSizeLimit:  1024 * 1024,
			BatchTickerDuration: 50 * time.Millisecond,
			RetryPolicy: config.RetryPolicy{
				NumRetries:    3,
				MinRetryDelay: time.Millisecond,
				MaxRetryDelay: 5 * time.Millisecond,
			},
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func TestProcessBatch_HotKeyOrderingIntraAndCrossBatch(t *testing.T) {
	var orderMu sync.Mutex
	var keyOrder []string

	sess := &recordingSession{
		execFn: func(_ context.Context, stmt string, values []any) error {
			// Inject artificial delay on earlier writes to expose any out-of-order race.
			if len(values) >= 2 && values[0] == "hot" {
				if seq, ok := values[1].(int); ok && seq%2 == 0 {
					time.Sleep(3 * time.Millisecond)
				}
				orderMu.Lock()
				keyOrder = append(keyOrder, fmt.Sprintf("%v", values[1]))
				orderMu.Unlock()
			}
			_ = stmt
			return nil
		},
	}

	cfg := testBulkCfg(4)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	// Submit 4 batches where each batch mutates "hot" 3 times + distinct keys.
	seq := 0
	var ackOrderMu sync.Mutex
	var ackOrder []int
	for batchNum := range 4 {
		bn := batchNum
		startSeq := seq
		seq += 3
		b.ProcessBatch(
			5,
			func(i int) (time.Time, string, []Model) {
				if i < 3 {
					return time.Now(), "hot", []Model{&Raw{
						Table:     "items",
						Document:  map[string]any{"a_key": "hot", "b_seq": startSeq + i},
						Operation: Upsert,
						ID:        "hot",
					}}
				}
				k := fmt.Sprintf("other-%d-%d", bn, i)
				return time.Now(), k, []Model{&Raw{
					Table:     "items",
					Document:  map[string]any{"a_key": k, "b_seq": i},
					Operation: Upsert,
					ID:        k,
				}}
			},
			func() {
				ackOrderMu.Lock()
				ackOrder = append(ackOrder, bn)
				ackOrderMu.Unlock()
			},
			func() {},
		)
	}
	b.Drain()

	wantOrder := make([]string, 12)
	for i := range 12 {
		wantOrder[i] = fmt.Sprintf("%d", i)
	}
	assert.Equal(t, wantOrder, keyOrder, "hot key writes must execute in strict DCP order across & within batches")
	assert.Equal(t, []int{0, 1, 2, 3}, ackOrder, "batch acks must fire in strict FIFO order")

	snap := b.SnapshotMetrics()
	assert.Equal(t, uint64(4), snap.BatchFlushesSuccess)
	assert.Greater(t, snap.BulkRequestByteSize, int64(0))
	assert.Greater(t, snap.KeyConflictWaitsTotal, uint64(0))
}

func TestBatchPerEvent_TimestampDeduplicationAndLoggedBatch(t *testing.T) {
	sess := &recordingSession{}
	cfg := testBulkCfg(1)
	cfg.Cassandra.BatchPerEvent = true
	cfg.Cassandra.BatchType = "logged"
	cfg.Cassandra.WriteTimestamp = "event_time"
	cfg.Cassandra.DefaultTTL = 30 * time.Second

	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	evTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return evTime, "doc1", []Model{
				&Raw{Table: "t1", Document: map[string]any{"id": "1"}, Operation: Upsert, ID: "1"},
				&Raw{Table: "t2", Document: map[string]any{"id": "1"}, Operation: Upsert, ID: "1"},
			}
		},
		func() {},
		func() {},
	)
	b.Drain()

	require.Len(t, sess.ops, 1)
	op := sess.ops[0]
	assert.True(t, op.isBat)
	assert.Equal(t, LoggedBatch, op.batTyp)
	assert.Equal(t, evTime.UnixMicro(), op.batTS)
	assert.NotContains(t, op.stmt, "USING TIMESTAMP", "inner batch statements must not repeat USING TIMESTAMP when batch.WithTimestamp is set")
	assert.Contains(t, op.stmt, "USING TTL ?")

	// Mixed explicit timestamps inside one batch: must NOT set batch-level timestamp and MUST keep per-statement USING TIMESTAMP.
	sess.ops = nil
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return evTime, "doc2", []Model{
				&Raw{Table: "t1", Document: map[string]any{"id": "2"}, Operation: Upsert, ID: "2", Timestamp: 1001},
				&Raw{Table: "t2", Document: map[string]any{"id": "2"}, Operation: Upsert, ID: "2", Timestamp: 1002},
			}
		},
		func() {},
		func() {},
	)
	b.Drain()
	require.Len(t, sess.ops, 1)
	assert.Equal(t, int64(0), sess.ops[0].batTS)
	assert.Contains(t, sess.ops[0].stmt, "USING TIMESTAMP ? AND TTL ?")
}

func TestCQLValidationTTLAndRawQuery(t *testing.T) {
	sess := &recordingSession{}
	cfg := testBulkCfg(1)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	// Insert with TS + sub-second TTL (rounds to 1s).
	q, vals, err := b.buildQueryAndValuesValidated(&Raw{
		Table:     "orders",
		Document:  map[string]any{"id": "1", "name": "a"},
		Operation: Upsert,
		Timestamp: 555,
		TTL:       500 * time.Millisecond,
	}, true)
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO ks.orders (id,name) VALUES (?,?) USING TIMESTAMP ? AND TTL ?", q)
	assert.Equal(t, []any{"1", "a", int64(555), int64(1)}, vals)

	// Update with TTL + TS.
	q, vals, err = b.buildQueryAndValuesValidated(&Raw{
		Table:     "orders",
		Document:  map[string]any{"name": "b"},
		Filter:    map[string]any{"id": "1"},
		Operation: Update,
		Timestamp: 777,
		TTL:       2 * time.Minute,
	}, true)
	require.NoError(t, err)
	assert.Equal(t, "UPDATE ks.orders USING TIMESTAMP ? AND TTL ? SET name = ? WHERE id = ?", q)
	assert.Equal(t, []any{int64(777), int64(120), "b", "1"}, vals)

	// Raw CQL query + barrier execution.
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "", []Model{
				&Raw{Operation: RawQuery, Query: "UPDATE ks.counters SET n = n + 1 WHERE id = ?", Values: []any{"c1"}},
			}
		},
		func() {},
		func() {},
	)
	require.Len(t, sess.ops, 1)
	assert.Equal(t, "UPDATE ks.counters SET n = n + 1 WHERE id = ?", sess.ops[0].stmt)

	// Validation rejects injection and empty payloads.
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Table: "bad;drop", Document: map[string]any{"id": 1}, Operation: Insert}, true)
	require.Error(t, err)
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Table: "orders", Document: map[string]any{"bad col": 1}, Operation: Insert}, true)
	require.Error(t, err)
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Table: "orders", Operation: Insert}, true)
	require.Error(t, err)
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Table: "orders", Document: map[string]any{"a": 1}, Operation: Update}, true)
	require.Error(t, err)
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Table: "orders", Operation: Delete}, true)
	require.Error(t, err)
	_, _, err = b.buildQueryAndValuesValidated(&Raw{Operation: RawQuery, Query: "   "}, true)
	require.Error(t, err)
}

type fakeReqError struct {
	code int
	msg  string
}

func (e fakeReqError) Code() int       { return e.code }
func (e fakeReqError) Message() string { return e.msg }
func (e fakeReqError) Error() string   { return e.msg }

func TestRetryLogicAndErrorClassification(t *testing.T) {
	assert.True(t, isRetryableCassandraError(gocql.ErrTimeoutNoResponse))
	assert.True(t, isRetryableCassandraError(gocql.ErrNoConnections))
	assert.True(t, isRetryableCassandraError(io.EOF))
	assert.True(t, isRetryableCassandraError(fakeReqError{code: cqlErrCodeOverloaded, msg: "overloaded"}))
	assert.True(t, isRetryableCassandraError(fakeReqError{code: cqlErrCodeUnavailable, msg: "unavailable"}))
	assert.True(t, isRetryableCassandraError(fakeReqError{code: cqlErrCodeWriteTimeout, msg: "write timeout"}))
	assert.False(t, isRetryableCassandraError(fakeReqError{code: cqlErrCodeInvalid, msg: "invalid"}))
	assert.False(t, isRetryableCassandraError(gocql.ErrSessionClosed))
	assert.False(t, isRetryableCassandraError(context.Canceled))

	assert.Equal(t, "timeout", classifyCassandraError(gocql.ErrTimeoutNoResponse))
	assert.Equal(t, "unavailable", classifyCassandraError(fakeReqError{code: cqlErrCodeUnavailable}))
	assert.Equal(t, "overloaded", classifyCassandraError(fakeReqError{code: cqlErrCodeOverloaded}))
	assert.Equal(t, "invalid", classifyCassandraError(fakeReqError{code: cqlErrCodeSyntax}))
	assert.Equal(t, "connection", classifyCassandraError(io.EOF))
	assert.Equal(t, "other", classifyCassandraError(errors.New("mystery")))

	var attempts atomic.Int32
	sess := &recordingSession{
		execFn: func(context.Context, string, []any) error {
			if attempts.Add(1) <= 2 {
				return gocql.ErrTimeoutNoResponse
			}
			return nil
		},
	}
	cfg := testBulkCfg(1)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	acked := false
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "k1", []Model{&Raw{Table: "t", Document: map[string]any{"id": "1"}, Operation: Upsert}}
		},
		func() { acked = true },
		func() {},
	)
	assert.True(t, acked)
	assert.Equal(t, int32(3), attempts.Load())
	assert.Equal(t, uint64(2), b.SnapshotMetrics().RetriedWritesTotal)
}

type testSinkHandler struct {
	initCalled  atomic.Bool
	closeCalled atomic.Bool
	successes   atomic.Int32
	errors      atomic.Int32
	panicOnErr  bool
}

func (h *testSinkHandler) OnInit(ctx *SinkResponseHandlerInitContext) {
	if ctx != nil && ctx.Session != nil && ctx.Keyspace != "" {
		h.initCalled.Store(true)
	}
}
func (h *testSinkHandler) Close()                                  { h.closeCalled.Store(true) }
func (h *testSinkHandler) OnSuccess(_ *SinkResponseHandlerContext) { h.successes.Add(1) }
func (h *testSinkHandler) OnError(ctx *SinkResponseHandlerContext) {
	h.errors.Add(1)
	if h.panicOnErr {
		panic(ctx.Err)
	}
}

func TestSinkResponseHandler_IsolationAndPanicAbort(t *testing.T) {
	sess := &recordingSession{
		execFn: func(_ context.Context, _ string, values []any) error {
			if len(values) > 0 && values[0] == "bad" {
				return fakeReqError{code: cqlErrCodeInvalid, msg: "invalid value"}
			}
			return nil
		},
	}

	handler := &testSinkHandler{}
	cfg := testBulkCfg(2)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess, SinkResponseHandler: handler})
	require.NoError(t, err)
	assert.True(t, handler.initCalled.Load())

	acked := atomic.Bool{}
	b.ProcessBatch(
		2,
		func(i int) (time.Time, string, []Model) {
			if i == 0 {
				return time.Now(), "good", []Model{&Raw{Table: "t", Document: map[string]any{"id": "good"}, Operation: Upsert}}
			}
			return time.Now(), "bad", []Model{&Raw{Table: "t", Document: map[string]any{"id": "bad"}, Operation: Upsert}}
		},
		func() { acked.Store(true) },
		func() {},
	)
	b.Drain()
	assert.True(t, acked.Load())
	assert.Equal(t, int32(1), handler.successes.Load())
	assert.Equal(t, int32(1), handler.errors.Load())
	assert.Equal(t, uint64(1), b.SnapshotMetrics().SinkHandlerErrorsTotal)

	b.Close()
	assert.True(t, handler.closeCalled.Load())
	assert.True(t, sess.closed.Load())

	// Panic inside OnError aborts without acking.
	panicHandler := &testSinkHandler{panicOnErr: true}
	b2, err := NewBulkWithOptions(testBulkCfg(2), func() {}, Options{Session: &recordingSession{
		execFn: func(context.Context, string, []any) error {
			return fakeReqError{code: cqlErrCodeInvalid, msg: "boom"}
		},
	}, SinkResponseHandler: panicHandler})
	require.NoError(t, err)
	defer b2.Close()

	acked2 := atomic.Bool{}
	b2.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "bad", []Model{&Raw{Table: "t", Document: map[string]any{"id": "bad"}, Operation: Upsert}}
		},
		func() { acked2.Store(true) },
		func() {},
	)
	fatal := b2.DrainErr()
	require.NotNil(t, fatal)
	assert.False(t, acked2.Load())
}

func TestAutoVsManualCheckpointAndEmptyActionsAck(t *testing.T) {
	sess := &recordingSession{}

	// Auto mode: commitFn is NOT called on every batch, but FlushPendingCommit invokes it on rebalance/shutdown.
	cfgAuto := testBulkCfg(2)
	cfgAuto.Dcp.Checkpoint.Type = "auto"
	bAuto, err := NewBulkWithOptions(cfgAuto, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer bAuto.Close()

	var commits atomic.Int32
	bAuto.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "k1", []Model{&Raw{Table: "t", Document: map[string]any{"id": "1"}, Operation: Upsert}}
		},
		func() {},
		func() { commits.Add(1) },
	)
	bAuto.Drain()
	assert.Equal(t, int32(0), commits.Load(), "auto checkpoint must not force commit on every batch")
	bAuto.FlushPendingCommit()
	assert.Equal(t, int32(1), commits.Load())

	// Manual mode: commitFn IS called after every flushed batch.
	cfgManual := testBulkCfg(1)
	cfgManual.Dcp.Checkpoint.Type = "manual"
	bManual, err := NewBulkWithOptions(cfgManual, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer bManual.Close()

	var manualCommits atomic.Int32
	bManual.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "k2", []Model{&Raw{Table: "t", Document: map[string]any{"id": "2"}, Operation: Upsert}}
		},
		func() {},
		func() { manualCommits.Add(1) },
	)
	assert.Equal(t, int32(1), manualCommits.Load())

	// Legacy AddActions must ack empty & nil-only action slices (fixes offset leak).
	var emptyAcked, nilAcked bool
	bAuto.AddActions(newListenerContext(func() { emptyAcked = true }), time.Now(), nil)
	bAuto.AddActions(newListenerContext(func() { nilAcked = true }), time.Now(), []Model{nil})
	assert.True(t, emptyAcked)
	assert.True(t, nilAcked)
}

func TestModelConvertOrderingKeyAndCacheCapAndShutdownCancel(t *testing.T) {
	var nilRaw *Raw
	assert.Nil(t, nilRaw.Convert())
	assert.Equal(t, "", nilRaw.orderingKey("ks", ""))

	r := &Raw{
		Keyspace:  "custom_ks",
		Table:     "orders",
		RowKey:    map[string]any{"b": 2, "a": 1},
		Operation: Upsert,
		Document:  map[string]any{"id": "1"},
		TTL:       time.Minute,
	}
	ea := r.Convert()
	require.NotNil(t, ea)
	assert.Equal(t, "custom_ks", ea.Keyspace)
	assert.Equal(t, time.Minute, ea.TTL)
	assert.Equal(t, "custom_ks\x00orders\x00a=1\x1fb=2", r.orderingKey("ks", ""))

	rDel := &Raw{Table: "orders", Filter: map[string]any{"id": "9"}, Operation: Delete}
	assert.Equal(t, "ks\x00orders\x00id=9", rDel.orderingKey("ks", ""))

	rRaw := &Raw{Operation: RawQuery, Query: "INSERT INTO ks.t (id) VALUES (?)", Values: []any{"1"}}
	assert.Equal(t, "", rRaw.orderingKey("ks", ""))

	// Cache cap eviction and empty batch pipelined ack + shutdown cancellation during blocked write.
	started := make(chan struct{})
	sess := &recordingSession{
		execFn: func(ctx context.Context, _ string, values []any) error {
			if len(values) > 0 && values[0] == "stall" {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	}
	cfg := testBulkCfg(2)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	b.maxCachedStmts = 2
	for i := range 5 {
		_, _, err := b.buildQueryAndValuesValidated(&Raw{
			Table:     fmt.Sprintf("tbl_%d", i),
			Document:  map[string]any{"id": i},
			Operation: Insert,
		}, false)
		require.NoError(t, err)
	}
	assert.LessOrEqual(t, b.SnapshotMetrics().PreparedStmtCacheSize, int64(2))

	// Empty pipelined batch still acks.
	emptyAck := atomic.Bool{}
	b.ProcessBatch(1, func(int) (time.Time, string, []Model) { return time.Now(), "k", nil }, func() { emptyAck.Store(true) }, func() {})
	b.Drain()
	assert.True(t, emptyAck.Load())

	// Blocked write cancels cleanly on MarkShuttingDown + Cancel.
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "stall", []Model{&Raw{Table: "t", Document: map[string]any{"id": "stall"}, Operation: Upsert}}
		},
		func() {},
		func() {},
	)
	<-started
	b.MarkShuttingDown()
	b.Cancel()
	b.Drain()
	assert.Nil(t, b.TakeFatalErr())
	b.Close()
}

func TestProcessBatchSync_PreCanceledContextDoesNotAck(t *testing.T) {
	sess := &recordingSession{}
	cfg := testBulkCfg(1) // concurrentRequest: 1 (sync path)
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	var acked, committed atomic.Bool
	b.ProcessBatch(
		2,
		func(i int) (time.Time, string, []Model) {
			if i == 0 {
				// Simulate shutdown drain timer canceling reqCtx while mapper is still running.
				b.MarkShuttingDown()
				b.Cancel()
			}
			return time.Now(), fmt.Sprintf("k%d", i), []Model{
				&Raw{Table: "items", Document: map[string]any{"id": fmt.Sprintf("k%d", i)}, Operation: Upsert},
			}
		},
		func() { acked.Store(true) },
		func() { committed.Store(true) },
	)

	assert.Empty(t, sess.ops, "no writes should run after parent context is canceled")
	assert.False(t, acked.Load(), "canceled batch must never be acknowledged")
	assert.False(t, committed.Load(), "canceled batch must never be committed")

	// Pre-canceled empty batch must also skip ack.
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) { return time.Now(), "empty", nil },
		func() { acked.Store(true) },
		func() { committed.Store(true) },
	)
	assert.False(t, acked.Load(), "empty batch under canceled context must not be acknowledged")
}

func TestRawQuery_IdempotencyGatedRetries(t *testing.T) {
	t.Run("non-idempotent raw query does not retry on ambiguous EOF", func(t *testing.T) {
		var attempts atomic.Int32
		sess := &recordingSession{
			execFn: func(context.Context, string, []any) error {
				attempts.Add(1)
				return io.EOF
			},
		}
		b, err := NewBulkWithOptions(testBulkCfg(1), func() {}, Options{Session: sess})
		require.NoError(t, err)
		defer b.Close()

		var acked bool
		assert.Panics(t, func() {
			b.ProcessBatch(
				1,
				func(int) (time.Time, string, []Model) {
					return time.Now(), "c1", []Model{
						&Raw{Operation: RawQuery, Query: "UPDATE ks.counters SET cnt = cnt + 1 WHERE id = ?", Values: []any{"c1"}},
					}
				},
				func() { acked = true },
				func() {},
			)
		})
		assert.Equal(t, int32(1), attempts.Load(), "non-idempotent raw query must not retry on ambiguous EOF")
		assert.False(t, acked)
	})

	t.Run("non-idempotent raw query inside batch does not retry on ambiguous EOF", func(t *testing.T) {
		var attempts atomic.Int32
		sess := &recordingSession{
			batchFn: func(context.Context, BatchType, int64, []string) error {
				attempts.Add(1)
				return io.EOF
			},
		}
		cfg := testBulkCfg(1)
		cfg.Cassandra.BatchPerEvent = true
		b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
		require.NoError(t, err)
		defer b.Close()

		assert.Panics(t, func() {
			b.ProcessBatch(
				1,
				func(int) (time.Time, string, []Model) {
					return time.Now(), "c1", []Model{
						&Raw{Table: "t", Document: map[string]any{"id": "1"}, Operation: Upsert},
						&Raw{Operation: RawQuery, Query: "UPDATE ks.counters SET cnt = cnt + 1 WHERE id = ?", Values: []any{"c1"}},
					}
				},
				func() {},
				func() {},
			)
		})
		assert.Equal(t, int32(1), attempts.Load(), "batch containing non-idempotent raw query must not retry on ambiguous EOF")
	})

	t.Run("explicit Idempotent true raw query retries on EOF", func(t *testing.T) {
		var attempts atomic.Int32
		sess := &recordingSession{
			execFn: func(context.Context, string, []any) error {
				if attempts.Add(1) == 1 {
					return io.EOF
				}
				return nil
			},
		}
		b, err := NewBulkWithOptions(testBulkCfg(1), func() {}, Options{Session: sess})
		require.NoError(t, err)
		defer b.Close()

		acked := false
		b.ProcessBatch(
			1,
			func(int) (time.Time, string, []Model) {
				return time.Now(), "k1", []Model{
					&Raw{
						Operation:  RawQuery,
						Query:      "INSERT INTO ks.items (id, val) VALUES (?, ?)",
						Values:     []any{"k1", "v1"},
						Idempotent: true,
					},
				}
			},
			func() { acked = true },
			func() {},
		)
		assert.Equal(t, int32(2), attempts.Load())
		assert.True(t, acked)
	})

	t.Run("non-idempotent raw query still retries unambiguous ErrNoConnections", func(t *testing.T) {
		var attempts atomic.Int32
		sess := &recordingSession{
			execFn: func(context.Context, string, []any) error {
				if attempts.Add(1) == 1 {
					return gocql.ErrNoConnections
				}
				return nil
			},
		}
		b, err := NewBulkWithOptions(testBulkCfg(1), func() {}, Options{Session: sess})
		require.NoError(t, err)
		defer b.Close()

		acked := false
		b.ProcessBatch(
			1,
			func(int) (time.Time, string, []Model) {
				return time.Now(), "c1", []Model{
					&Raw{Operation: RawQuery, Query: "UPDATE ks.counters SET cnt = cnt + 1 WHERE id = ?", Values: []any{"c1"}},
				}
			},
			func() { acked = true },
			func() {},
		)
		assert.Equal(t, int32(2), attempts.Load())
		assert.True(t, acked)
	})
}

func TestBulkPipeline_PendingAcksBoundedBackpressure(t *testing.T) {
	slowStarted := make(chan struct{})
	slowRelease := make(chan struct{})

	sess := &recordingSession{
		execFn: func(_ context.Context, _ string, values []any) error {
			if len(values) > 0 && values[0] == "slow-0" {
				close(slowStarted)
				<-slowRelease
			}
			return nil
		},
	}

	cfg := testBulkCfg(4) // maxInFlight=4 => maxPendingAcks=8
	b, err := NewBulkWithOptions(cfg, func() {}, Options{Session: sess})
	require.NoError(t, err)
	defer b.Close()

	const totalBatches = 40
	var ackMu sync.Mutex
	ackOrder := make([]int, 0, totalBatches)
	recordAck := func(idx int) func() {
		return func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, idx)
			ackMu.Unlock()
		}
	}

	// Submit slow head-of-line batch #0.
	b.ProcessBatch(
		1,
		func(int) (time.Time, string, []Model) {
			return time.Now(), "slow-0", []Model{
				&Raw{Table: "items", Document: map[string]any{"id": "slow-0"}, Operation: Upsert, ID: "slow-0"},
			}
		},
		recordAck(0),
		func() {},
	)
	<-slowStarted

	var entered atomic.Int32
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 1; i < totalBatches; i++ {
			idx := i
			key := fmt.Sprintf("fast-%d", idx)
			b.ProcessBatch(
				1,
				func(int) (time.Time, string, []Model) {
					entered.Add(1)
					return time.Now(), key, []Model{
						&Raw{Table: "items", Document: map[string]any{"id": key}, Operation: Upsert, ID: key},
					}
				},
				recordAck(idx),
				func() {},
			)
		}
	}()

	// Wait until pendingAcks reaches the cap (8) and confirm backpressure halts further ingestion.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b.SnapshotMetrics().PendingAcks == int64(b.pipeline.maxPendingAcks) && b.SnapshotMetrics().SlotWaitsTotal > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)

	snap := b.SnapshotMetrics()
	assert.Equal(t, int64(b.pipeline.maxPendingAcks), snap.PendingAcks, "pending acks must be capped at maxPendingAcks")
	assert.LessOrEqual(t, int(entered.Load()), b.pipeline.maxPendingAcks, "backpressure must stop mapping once pendingAcks cap is reached")
	assert.Greater(t, snap.SlotWaitsTotal, uint64(0))

	// Release head-of-line batch and verify all batches drain & ack in strict FIFO order.
	close(slowRelease)
	select {
	case <-producerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not finish after releasing slow batch")
	}
	b.Drain()

	wantOrder := make([]int, totalBatches)
	for i := range totalBatches {
		wantOrder[i] = i
	}
	ackMu.Lock()
	assert.Equal(t, wantOrder, ackOrder)
	ackMu.Unlock()
	assert.Equal(t, int64(0), b.SnapshotMetrics().PendingAcks)
}
