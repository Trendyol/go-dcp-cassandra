package cassandra

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelTrace "go.opentelemetry.io/otel/trace"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

const (
	writeTimestampNone          = "none"
	writeTimestampEventTime     = "event_time"
	writeTimestampNow           = "now"
	defaultShutdownDrainTimeout = 15 * time.Second
	defaultSessionCloseTimeout  = 5 * time.Second
	canceledSessionCloseTimeout = 2 * time.Second
)

// Options supplies optional hooks and injected dependencies when building a Bulk processor.
type Options struct {
	Session             Session
	SinkResponseHandler SinkResponseHandler
	Tracer              otelTrace.Tracer
}

// BatchItem represents a single action to be written to Cassandra,
// along with its ack function and the DCP event ID it belongs to.
type BatchItem struct {
	Model       Model
	Ack         func()
	EventID     int64
	orderingKey string
	estBytes    int
}

// Mapper is kept for backward compatibility with callers referencing cassandra.Mapper.
type Mapper func(event any) []Model

// BulkBuilder is kept for backward compatibility.
type BulkBuilder struct{}

// Metric exposes legacy snapshot gauges for Prometheus compatibility.
type Metric struct {
	ProcessLatencyMs            int64
	BulkRequestProcessLatencyMs int64
	BulkRequestSize             int64
	BulkRequestByteSize         int64
}

// Bulk coordinates batched, ordered, retryable Cassandra writes with FIFO DCP acking.
type Bulk struct {
	reqCtx              context.Context
	reqCancel           context.CancelFunc
	tracer              otelTrace.Tracer
	session             Session
	sinkResponseHandler SinkResponseHandler
	pipeline            *bulkPipeline
	inFlightSem         chan struct{}
	dcpCheckpointCommit func()
	preparedStmts       map[string]string
	metric              *Metric
	metrics             *bulkMetrics
	shutdownCh          chan struct{}
	shutdownDoneCh      chan struct{}
	flushDone           chan struct{}
	batchTicker         *time.Ticker
	keyspace            string
	writeTimestamp      string
	batchBuffer         []BatchItem
	batchMutex          sync.Mutex
	preparedStmtsMutex  sync.RWMutex
	flushMu             sync.Mutex
	commitMu            sync.Mutex
	pendingCommitFn     func()
	closeOnce           sync.Once
	shutdownChOnce      sync.Once
	shutdownDoneOnce    sync.Once
	batchTickerDuration time.Duration
	timeout             time.Duration
	defaultTTL          time.Duration
	retryMinDelay       time.Duration
	retryMaxDelay       time.Duration
	maxRetries          int
	maxCachedStmts      int
	maxInFlightRequests int
	concurrentRequest   int
	batchSizeLimit      int
	batchByteSizeLimit  int
	currentBatchSize    int
	currentByteSize     int
	batchType           BatchType
	isDcpRebalancing    int32
	eventCounter        int64
	batchPerEvent       bool
	autoCheckpoint      bool
	forceCommit         atomic.Bool
	stopping            atomic.Bool
	shuttingDown        atomic.Bool
	explicitClose       atomic.Bool
	closed              atomic.Bool
	flusherStarted      atomic.Bool
}

// NewBulk creates a Bulk processor opening a new Cassandra session from cfg.
func NewBulk(cfg *config.Connector, dcpCheckpointCommit func()) (*Bulk, error) {
	return NewBulkWithOptions(cfg, dcpCheckpointCommit, Options{})
}

type resolvedBulkParams struct {
	tickerDur           time.Duration
	timeout             time.Duration
	minDelay            time.Duration
	maxDelay            time.Duration
	maxRetries          int
	maxInFlightRequests int
	concurrentRequest   int
	batchType           BatchType
	autoCheckpoint      bool
}

func resolveBulkParams(cfg *config.Connector) resolvedBulkParams {
	tickerDur := cfg.Cassandra.BatchTickerDuration
	if tickerDur <= 0 {
		tickerDur = config.DefaultBatchTickerDuration
	}
	timeout := cfg.Cassandra.Timeout
	if timeout <= 0 {
		timeout = config.DefaultTimeout
	}
	maxRetries := max(cfg.Cassandra.RetryPolicy.NumRetries, 0)
	minDelay := cfg.Cassandra.RetryPolicy.MinRetryDelay
	if minDelay <= 0 {
		minDelay = config.DefaultMinRetryDelay
	}
	maxDelay := cfg.Cassandra.RetryPolicy.MaxRetryDelay
	if maxDelay <= 0 {
		maxDelay = config.DefaultMaxRetryDelay
	}
	if maxDelay < minDelay {
		maxDelay = minDelay
	}
	bt := UnloggedBatch
	if cfg.Cassandra.BatchType == "logged" {
		bt = LoggedBatch
	}
	cpType, err := config.NormalizeCheckpointType(cfg.Dcp.Checkpoint.Type)
	if err != nil {
		cpType = "auto"
	}
	return resolvedBulkParams{
		tickerDur:           tickerDur,
		timeout:             timeout,
		minDelay:            minDelay,
		maxDelay:            maxDelay,
		maxRetries:          maxRetries,
		maxInFlightRequests: max(cfg.Cassandra.MaxInFlightRequests, 1),
		concurrentRequest:   max(cfg.Cassandra.ConcurrentRequest, 1),
		batchType:           bt,
		autoCheckpoint:      cpType == "auto",
	}
}

// NewBulkWithOptions creates a Bulk processor with optional injected session, sink handler, and tracer.
func NewBulkWithOptions(cfg *config.Connector, dcpCheckpointCommit func(), opts Options) (*Bulk, error) {
	if cfg == nil {
		return nil, errors.New("connector config cannot be nil")
	}
	session := opts.Session
	if session == nil {
		var err error
		session, err = NewCassandraSession(cfg.Cassandra)
		if err != nil {
			return nil, err
		}
	}

	if opts.SinkResponseHandler != nil {
		if init, ok := opts.SinkResponseHandler.(SinkResponseHandlerInitializer); ok {
			init.OnInit(&SinkResponseHandlerInitContext{
				Session:  session,
				Keyspace: cfg.Cassandra.Keyspace,
			})
		}
	}

	tracer := opts.Tracer
	if tracer == nil {
		tracer = otel.Tracer("github.com/Trendyol/go-dcp-cassandra")
	}

	p := resolveBulkParams(cfg)
	initialDone := make(chan struct{})
	close(initialDone)
	reqCtx, reqCancel := context.WithCancel(context.Background())

	var pipe *bulkPipeline
	if p.concurrentRequest > 1 {
		pipe = newBulkPipeline(p.concurrentRequest, cfg.Cassandra.BatchSizeLimit)
	}

	return &Bulk{
		reqCtx:              reqCtx,
		reqCancel:           reqCancel,
		tracer:              tracer,
		session:             session,
		sinkResponseHandler: opts.SinkResponseHandler,
		pipeline:            pipe,
		inFlightSem:         make(chan struct{}, p.maxInFlightRequests),
		keyspace:            cfg.Cassandra.Keyspace,
		dcpCheckpointCommit: dcpCheckpointCommit,
		shutdownCh:          make(chan struct{}),
		shutdownDoneCh:      make(chan struct{}),
		metric:              &Metric{},
		metrics:             newBulkMetrics(),
		preparedStmts:       make(map[string]string),
		maxCachedStmts:      max(cfg.Cassandra.MaxPreparedStmts*4, defaultMaxCachedStmts),
		batchBuffer:         make([]BatchItem, 0, max(cfg.Cassandra.BatchSizeLimit, 16)),
		batchSizeLimit:      max(cfg.Cassandra.BatchSizeLimit, 1),
		batchByteSizeLimit:  max(cfg.Cassandra.BatchByteSizeLimit, 1),
		batchTickerDuration: p.tickerDur,
		batchTicker:         time.NewTicker(p.tickerDur),
		timeout:             p.timeout,
		defaultTTL:          cfg.Cassandra.DefaultTTL,
		maxRetries:          p.maxRetries,
		retryMinDelay:       p.minDelay,
		retryMaxDelay:       p.maxDelay,
		maxInFlightRequests: p.maxInFlightRequests,
		concurrentRequest:   p.concurrentRequest,
		batchPerEvent:       cfg.Cassandra.BatchPerEvent,
		batchType:           p.batchType,
		writeTimestamp:      cfg.Cassandra.WriteTimestamp,
		autoCheckpoint:      p.autoCheckpoint,
		flushDone:           initialDone,
	}, nil
}

// GetSession returns the underlying Cassandra Session.
func (b *Bulk) GetSession() Session {
	if b == nil {
		return nil
	}
	return b.session
}

// IsClosed reports whether Close has been initiated.
func (b *Bulk) IsClosed() bool {
	return b == nil || b.closed.Load()
}

// IsStopping reports whether the connector is draining for shutdown.
func (b *Bulk) IsStopping() bool {
	return b != nil && (b.stopping.Load() || b.shuttingDown.Load())
}

// SetStopping marks the bulk processor as stopping so background fatal errors are deferred rather than panicking mid-drain.
func (b *Bulk) SetStopping() {
	if b != nil {
		b.stopping.Store(true)
	}
}

// MarkShuttingDown marks shutdown in progress and wakes waiting pipeline slots.
func (b *Bulk) MarkShuttingDown() {
	if b == nil {
		return
	}
	b.shuttingDown.Store(true)
	b.stopping.Store(true)
	if b.pipeline != nil {
		b.pipeline.wake()
	}
}

// MarkExplicitClose records that Close was explicitly invoked by the caller.
func (b *Bulk) MarkExplicitClose() {
	if b != nil {
		b.explicitClose.Store(true)
	}
}

// SetForceCommit forces synchronous commits after each batch (for manual checkpoint mode or tests).
func (b *Bulk) SetForceCommit(force bool) {
	if b != nil {
		b.forceCommit.Store(force)
	}
}

// Cancel aborts in-flight Cassandra requests and wakes blocked waiters.
func (b *Bulk) Cancel() {
	if b == nil {
		return
	}
	if b.pipeline != nil {
		b.pipeline.cancel()
	}
	if b.reqCancel != nil {
		b.reqCancel()
	}
}

// TakeFatalErr returns and clears any deferred fatal error captured during pipelined execution.
func (b *Bulk) TakeFatalErr() any {
	if b == nil || b.pipeline == nil {
		return nil
	}
	return b.pipeline.takeFatalErr()
}

// Drain waits for all in-flight pipelined and legacy flushes to complete, panicking on fatal errors unless stopping.
func (b *Bulk) Drain() {
	if b == nil {
		return
	}
	b.drainLegacyFlush()
	if b.pipeline != nil {
		b.pipeline.drain(b, true)
	}
}

// DrainErr waits for all in-flight writes and returns any fatal error without panicking.
func (b *Bulk) DrainErr() any {
	if b == nil {
		return nil
	}
	b.drainLegacyFlush()
	if b.pipeline != nil {
		return b.pipeline.drainErr()
	}
	return nil
}

func (b *Bulk) drainLegacyFlush() {
	b.batchMutex.Lock()
	if len(b.batchBuffer) > 0 {
		b.flushLocked()
	}
	b.batchMutex.Unlock()

	b.flushMu.Lock()
	done := b.flushDone
	b.flushMu.Unlock()
	if done != nil {
		<-done
	}
}

// RecordMapperDuration records mapper execution time in Prometheus metrics.
func (b *Bulk) RecordMapperDuration(d time.Duration) {
	if b != nil && b.metrics != nil {
		b.metrics.mapperDuration.observe(d.Seconds())
	}
}

// RecordSkippedEvents increments the skipped DCP event counter.
func (b *Bulk) RecordSkippedEvents(n uint64) {
	if b != nil && b.metrics != nil && n > 0 {
		b.metrics.skippedEventsTotal.Add(n)
	}
}

func (b *Bulk) shouldCommitEveryBatch() bool {
	return b.forceCommit.Load() || !b.autoCheckpoint
}

func (b *Bulk) onBatchAcked(commitFn func()) {
	if commitFn == nil {
		return
	}
	if b.shouldCommitEveryBatch() {
		commitFn()
		return
	}
	b.commitMu.Lock()
	b.pendingCommitFn = commitFn
	b.commitMu.Unlock()
}

// FlushPendingCommit invokes any pending commit function when manual commit is active,
// or commits pending acknowledged checkpoints on rebalance/shutdown.
func (b *Bulk) FlushPendingCommit() {
	if b == nil {
		return
	}
	b.commitMu.Lock()
	fn := b.pendingCommitFn
	b.pendingCommitFn = nil
	b.commitMu.Unlock()
	if fn != nil {
		fn()
		return
	}
	if b.shouldCommitEveryBatch() && b.dcpCheckpointCommit != nil {
		b.dcpCheckpointCommit()
	}
}

// ProcessBatch processes a go-dcp BatchConsumer batch through either the synchronous path
// (concurrentRequest == 1) or the pipelined concurrent path (concurrentRequest > 1), preserving
// per-(keyspace, table, key) ordering and FIFO acking.
func (b *Bulk) ProcessBatch(
	count int,
	mapItem func(i int) (eventTime time.Time, docKey string, actions []Model),
	ackFn func(),
	commitFn func(),
) {
	if b == nil || b.IsClosed() {
		return
	}
	if b.pipeline == nil {
		b.processBatchSync(count, mapItem, ackFn, commitFn)
		return
	}
	b.processBatchPipelined(count, mapItem, ackFn, commitFn)
}

func (b *Bulk) processBatchSync(
	count int,
	mapItem func(i int) (eventTime time.Time, docKey string, actions []Model),
	ackFn func(),
	commitFn func(),
) {
	items := make([]BatchItem, 0, count)
	var totalBytes int64
	var latestEventTime time.Time

	for i := range count {
		evTime, docKey, actions := mapItem(i)
		if evTime.After(latestEventTime) {
			latestEventTime = evTime
		}
		if len(actions) == 0 {
			continue
		}
		ts := b.resolveTimestamp(evTime)
		eventID := atomic.AddInt64(&b.eventCounter, 1)
		for _, act := range actions {
			if act == nil {
				continue
			}
			b.applyTimestamp(act, ts)
			est := estimateSize(act)
			totalBytes += int64(est)
			items = append(items, BatchItem{
				Model:       act,
				EventID:     eventID,
				orderingKey: b.orderingKeyFor(act, docKey),
				estBytes:    est,
			})
		}
	}

	if len(items) == 0 {
		if b.IsClosed() || (b.reqCtx != nil && b.reqCtx.Err() != nil) {
			return
		}
		if ackFn != nil {
			ackFn()
		}
		b.onBatchAcked(commitFn)
		return
	}

	panicVal, canceled := b.executeBatchSafe(items, totalBytes, latestEventTime)
	if panicVal != nil {
		if !b.IsStopping() && !b.IsClosed() {
			panic(panicVal)
		}
		return
	}
	if canceled {
		return
	}
	if ackFn != nil {
		ackFn()
	}
	b.onBatchAcked(commitFn)
}

func (b *Bulk) processBatchPipelined(
	count int,
	mapItem func(i int) (eventTime time.Time, docKey string, actions []Model),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingHeld := true
	defer func() {
		if mappingHeld {
			b.pipeline.endMapping()
		}
	}()

	slot, ok := b.pipeline.acquireSlot(b, count)
	if !ok {
		return
	}

	for i := range count {
		evTime, docKey, actions := mapItem(i)
		if len(actions) == 0 {
			continue
		}
		ts := b.resolveTimestamp(evTime)
		eventID := atomic.AddInt64(&b.eventCounter, 1)
		for _, act := range actions {
			if act == nil {
				continue
			}
			b.applyTimestamp(act, ts)
			est := int64(estimateSize(act))
			slot.add(BatchItem{Model: act, EventID: eventID}, est, b.orderingKeyFor(act, docKey), evTime)
		}
	}

	if len(slot.items) == 0 {
		b.pipeline.recycleSlot(slot, b.batchSizeLimit)
		b.pipeline.endMapping()
		mappingHeld = false
		b.pipeline.submitEmpty(b, ackFn, commitFn)
		return
	}

	mappingHeld = false
	b.pipeline.submit(b, slot, ackFn, commitFn, true)
}

func (b *Bulk) applyTimestamp(model Model, ts int64) {
	if ts == 0 {
		return
	}
	if raw, ok := model.(*Raw); ok && raw.Timestamp == 0 {
		raw.Timestamp = ts
	}
}

func (b *Bulk) orderingKeyFor(model Model, docKey string) string {
	if raw, ok := model.(*Raw); ok {
		return raw.orderingKey(b.keyspace, docKey)
	}
	if docKey != "" {
		return b.keyspace + "\x00\x00" + docKey
	}
	return ""
}

// StartBulk runs the legacy ticker-driven flush loop until Close is called.
func (b *Bulk) StartBulk() {
	if !b.flusherStarted.CompareAndSwap(false, true) {
		return
	}
	defer b.shutdownDoneOnce.Do(func() {
		if b.shutdownDoneCh != nil {
			close(b.shutdownDoneCh)
		}
	})
	for {
		select {
		case <-b.batchTicker.C:
			b.batchMutex.Lock()
			b.flushLocked()
			b.batchMutex.Unlock()

		case <-b.shutdownCh:
			b.batchTicker.Stop()
			b.batchMutex.Lock()
			b.flushLocked()
			b.batchMutex.Unlock()
			b.flushMu.Lock()
			done := b.flushDone
			b.flushMu.Unlock()
			if done != nil {
				<-done
			}
			return
		}
	}
}

// Close flushes remaining items, waits for in-flight writes (bounded by shutdown timeout),
// closes optional SinkResponseHandlerCloser, and closes the Cassandra session.
func (b *Bulk) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		b.stopping.Store(true)
		if b.batchTicker != nil {
			b.batchTicker.Stop()
		}
		if b.flusherStarted.Load() {
			b.shutdownChOnce.Do(func() {
				if b.shutdownCh != nil {
					close(b.shutdownCh)
				}
			})
			if b.shutdownDoneCh != nil {
				select {
				case <-b.shutdownDoneCh:
				case <-time.After(defaultShutdownDrainTimeout):
					b.Cancel()
					<-b.shutdownDoneCh
				}
			}
		} else {
			b.drainLegacyFlush()
		}

		if b.pipeline != nil {
			b.pipeline.wake()
			done := make(chan struct{})
			go func() {
				b.pipeline.drain(b, false)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(defaultShutdownDrainTimeout):
				b.Cancel()
				<-done
			}
		}

		wasCanceled := b.reqCtx != nil && b.reqCtx.Err() != nil
		if b.reqCancel != nil {
			b.reqCancel()
		}
		if b.sinkResponseHandler != nil {
			if closer, ok := b.sinkResponseHandler.(SinkResponseHandlerCloser); ok {
				closer.Close()
			}
		}
		if b.session != nil {
			b.closeSessionBounded(wasCanceled)
		}
	})
}

func (b *Bulk) closeSessionBounded(alreadyCanceled bool) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.session.Close()
	}()
	limit := defaultSessionCloseTimeout
	if alreadyCanceled {
		limit = canceledSessionCloseTimeout
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		logger.Log.Warn("cassandra session close timed out; continuing shutdown", "timeout", limit)
	}
}

// AddActions buffers actions from the legacy listener path and flushes when limits are reached.
func (b *Bulk) AddActions(ctx *models.ListenerContext, eventTime time.Time, actions []Model) {
	if atomic.LoadInt32(&b.isDcpRebalancing) != 0 {
		logger.Log.Warn("could not add new message to batch while rebalancing")
		return
	}

	if b.metric != nil {
		atomic.StoreInt64(&b.metric.ProcessLatencyMs, time.Since(eventTime).Milliseconds())
	}

	if len(actions) == 0 {
		if ctx != nil && ctx.Ack != nil {
			ctx.Ack()
		}
		return
	}

	var once sync.Once
	ackFn := func() {
		if ctx != nil && ctx.Ack != nil {
			once.Do(ctx.Ack)
		}
	}

	timestamp := b.resolveTimestamp(eventTime)
	eventID := atomic.AddInt64(&b.eventCounter, 1)

	totalSize := 0
	items := make([]BatchItem, 0, len(actions))
	for _, action := range actions {
		if action == nil {
			continue
		}
		b.applyTimestamp(action, timestamp)
		est := estimateSize(action)
		items = append(items, BatchItem{
			Model:       action,
			Ack:         ackFn,
			EventID:     eventID,
			orderingKey: b.orderingKeyFor(action, ""),
			estBytes:    est,
		})
		totalSize += est
	}

	if len(items) == 0 {
		ackFn()
		return
	}

	b.batchMutex.Lock()

	if len(b.batchBuffer) > 0 &&
		(b.currentBatchSize+len(items) > b.batchSizeLimit ||
			b.currentByteSize+totalSize > b.batchByteSizeLimit) {
		b.flushLocked()
	}

	b.batchBuffer = append(b.batchBuffer, items...)
	b.currentBatchSize += len(items)
	b.currentByteSize += totalSize

	if b.currentBatchSize >= b.batchSizeLimit || b.currentByteSize >= b.batchByteSizeLimit {
		b.flushLocked()
	}

	b.batchMutex.Unlock()
}

// flushLocked swaps the active buffer and dispatches a background flush.
// Must be called with batchMutex held.
func (b *Bulk) flushLocked() {
	if atomic.LoadInt32(&b.isDcpRebalancing) != 0 || len(b.batchBuffer) == 0 {
		return
	}

	b.flushMu.Lock()
	prevDone := b.flushDone
	b.flushMu.Unlock()

	b.batchMutex.Unlock()
	if prevDone != nil {
		<-prevDone
	}
	b.batchMutex.Lock()

	if atomic.LoadInt32(&b.isDcpRebalancing) != 0 || len(b.batchBuffer) == 0 {
		return
	}

	batch := b.batchBuffer
	b.batchBuffer = make([]BatchItem, 0, max(b.batchSizeLimit, 16))
	b.currentBatchSize = 0
	b.currentByteSize = 0

	if b.batchTicker != nil && b.batchTickerDuration > 0 {
		b.batchTicker.Reset(b.batchTickerDuration)
	}

	thisDone := make(chan struct{})
	b.flushMu.Lock()
	b.flushDone = thisDone
	b.flushMu.Unlock()

	parent := b.reqCtx
	if parent == nil {
		parent = context.Background()
	}
	go b.runFlush(parent, batch, thisDone)
}

func (b *Bulk) runFlush(ctx context.Context, batch []BatchItem, thisDone chan struct{}) {
	defer close(thisDone)

	var estBytes int64
	for i := range batch {
		if batch[i].estBytes > 0 {
			estBytes += int64(batch[i].estBytes)
		} else {
			estBytes += int64(estimateSize(batch[i].Model))
		}
	}

	panicVal, canceled := b.executeBatchWithContext(ctx, batch, estBytes, time.Time{})
	if panicVal != nil {
		panic(panicVal)
	}
	if canceled {
		return
	}

	for _, item := range batch {
		if item.Ack != nil {
			item.Ack()
		}
	}

	if b.dcpCheckpointCommit != nil && b.shouldCommitEveryBatch() {
		b.dcpCheckpointCommit()
	}
}

func (b *Bulk) executeBatchSafe(batch []BatchItem, estBytes int64, eventTime time.Time) (panicVal any, canceled bool) {
	parent := b.reqCtx
	if parent == nil {
		parent = context.Background()
	}
	return b.executeBatchWithContext(parent, batch, estBytes, eventTime)
}

func (b *Bulk) executeBatchWithContext(
	ctx context.Context,
	batch []BatchItem,
	estBytes int64,
	eventTime time.Time,
) (panicVal any, canceled bool) {
	if len(batch) == 0 {
		return nil, false
	}

	tracer := b.tracer
	if tracer == nil {
		tracer = otel.Tracer("github.com/Trendyol/go-dcp-cassandra")
	}
	ctx, span := tracer.Start(ctx, "cassandra.flush",
		otelTrace.WithAttributes(attribute.Int("batch.size", len(batch))),
	)
	defer span.End()

	started := time.Now()
	units := b.buildExecUnits(batch)
	waves := buildOrderedWaves(units)

	batchCtx, batchCancel := context.WithCancel(ctx)
	defer batchCancel()

	var fatalMu sync.Mutex
	var firstFatal any
	var firstCancel bool

	recordFatal := func(val any) {
		fatalMu.Lock()
		if firstFatal == nil {
			firstFatal = val
		}
		fatalMu.Unlock()
		batchCancel()
	}
	recordCancel := func() {
		fatalMu.Lock()
		firstCancel = true
		fatalMu.Unlock()
		batchCancel()
	}

	for _, wave := range waves {
		if batchCtx.Err() != nil {
			break
		}
		b.executeWave(batchCtx, wave, recordFatal, recordCancel)
	}

	if firstFatal == nil && !firstCancel && ctx.Err() != nil {
		if b.isShutdownCancellation(ctx.Err()) || errors.Is(ctx.Err(), context.Canceled) {
			firstCancel = true
		} else {
			firstFatal = ctx.Err()
		}
	}

	dur := time.Since(started)
	failed := firstFatal != nil || firstCancel
	b.recordBatchMetrics(dur, eventTime, len(batch), estBytes, failed)

	if firstFatal != nil {
		if err, ok := firstFatal.(error); ok {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		} else {
			span.SetStatus(codes.Error, fmt.Sprint(firstFatal))
		}
		return firstFatal, false
	}
	if firstCancel {
		return nil, true
	}
	return nil, false
}

type execUnit struct {
	items      []BatchItem
	keys       []string
	hasBarrier bool
}

func (b *Bulk) buildExecUnits(batch []BatchItem) []execUnit {
	if !b.batchPerEvent {
		units := make([]execUnit, 0, len(batch))
		for _, it := range batch {
			if it.Model == nil {
				continue
			}
			k := it.orderingKey
			if k == "" {
				k = b.orderingKeyFor(it.Model, "")
			}
			u := execUnit{items: []BatchItem{it}}
			if k == "" {
				u.hasBarrier = true
			} else {
				u.keys = []string{k}
			}
			units = append(units, u)
		}
		return units
	}

	seen := make(map[int64]int, len(batch))
	units := make([]execUnit, 0, len(batch))
	for _, it := range batch {
		if it.Model == nil {
			continue
		}
		k := it.orderingKey
		if k == "" {
			k = b.orderingKeyFor(it.Model, "")
		}
		idx, ok := seen[it.EventID]
		if !ok {
			idx = len(units)
			seen[it.EventID] = idx
			units = append(units, execUnit{items: []BatchItem{it}})
		} else {
			units[idx].items = append(units[idx].items, it)
		}
		if k == "" {
			units[idx].hasBarrier = true
		} else if !containsString(units[idx].keys, k) {
			units[idx].keys = append(units[idx].keys, k)
		}
	}
	return units
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// buildOrderedWaves groups units into waves separated by unkeyed barriers.
// Within each wave, units sharing any ordering key are placed in the same chain
// in strict DCP order, while independent chains execute in parallel.
func buildOrderedWaves(units []execUnit) [][][]execUnit {
	var waves [][][]execUnit
	var seg []execUnit
	flushSeg := func() {
		if len(seg) == 0 {
			return
		}
		waves = append(waves, buildChainsForSegment(seg))
		seg = nil
	}
	for _, u := range units {
		if u.hasBarrier {
			flushSeg()
			waves = append(waves, [][]execUnit{{u}})
			continue
		}
		seg = append(seg, u)
	}
	flushSeg()
	return waves
}

func buildChainsForSegment(units []execUnit) [][]execUnit {
	// Union-find over unit indices sharing any ordering key preserves exact arrival order.
	parent := make([]int, len(units))
	for i := range parent {
		parent[i] = i
	}
	find := func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	unite := func(a, b int) {
		ra, rb := find(a), find(b)
		if ra != rb {
			if ra < rb {
				parent[rb] = ra
			} else {
				parent[ra] = rb
			}
		}
	}

	keyOwner := make(map[string]int, len(units))
	for i, u := range units {
		for _, k := range u.keys {
			if prev, ok := keyOwner[k]; ok {
				unite(prev, i)
			} else {
				keyOwner[k] = i
			}
		}
	}

	rootToChain := make(map[int]int, len(units))
	chains := make([][]execUnit, 0, len(units))
	for i, u := range units {
		root := find(i)
		cIdx, ok := rootToChain[root]
		if !ok {
			cIdx = len(chains)
			rootToChain[root] = cIdx
			chains = append(chains, []execUnit{u})
		} else {
			chains[cIdx] = append(chains[cIdx], u)
		}
	}
	return chains
}

func (b *Bulk) executeWave(
	ctx context.Context,
	chains [][]execUnit,
	recordFatal func(any),
	recordCancel func(),
) {
	if len(chains) == 0 {
		return
	}
	if len(chains) == 1 {
		b.runChain(ctx, chains[0], recordFatal, recordCancel)
		return
	}

	workers := min(len(chains), max(b.maxInFlightRequests, 1))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(chains) {
					return
				}
				b.runChain(ctx, chains[idx], recordFatal, recordCancel)
			}
		}()
	}
	wg.Wait()
}

func (b *Bulk) runChain(
	ctx context.Context,
	chain []execUnit,
	recordFatal func(any),
	recordCancel func(),
) {
	for _, u := range chain {
		if ctx.Err() != nil {
			if b.isShutdownCancellation(ctx.Err()) {
				recordCancel()
			}
			return
		}
		if len(u.items) == 1 {
			if fatal, canceled := b.executeSingleSafe(ctx, u.items[0]); fatal != nil {
				recordFatal(fatal)
				return
			} else if canceled {
				recordCancel()
				return
			}
			continue
		}
		if fatal, canceled := b.executeBatchUnitSafe(ctx, u.items); fatal != nil {
			recordFatal(fatal)
			return
		} else if canceled {
			recordCancel()
			return
		}
	}
}

func (b *Bulk) acquireRequestSlot(ctx context.Context) bool {
	if b.inFlightSem == nil {
		if b.metrics != nil {
			b.metrics.inFlightRequests.Add(1)
		}
		return true
	}
	select {
	case b.inFlightSem <- struct{}{}:
		if b.metrics != nil {
			b.metrics.inFlightRequests.Add(1)
		}
		return true
	case <-ctx.Done():
		return false
	}
}

func (b *Bulk) releaseRequestSlot() {
	if b.metrics != nil {
		b.metrics.inFlightRequests.Add(-1)
	}
	if b.inFlightSem != nil {
		<-b.inFlightSem
	}
}

func (b *Bulk) executeSingleSafe(ctx context.Context, item BatchItem) (fatal any, canceled bool) {
	if item.Model == nil {
		return nil, false
	}
	rawModel, ok := item.Model.(*Raw)
	if !ok {
		return nil, false
	}
	if !b.acquireRequestSlot(ctx) {
		return nil, b.isShutdownCancellation(ctx.Err())
	}
	defer b.releaseRequestSlot()

	err := b.execSingleWithRetry(ctx, rawModel)
	if err != nil && b.isShutdownCancellation(err) {
		return nil, true
	}

	if b.sinkResponseHandler != nil {
		if hp := b.invokeSinkHandler(rawModel, err); hp != nil {
			if hErr, ok := hp.(error); ok && b.isShutdownCancellation(hErr) {
				return nil, true
			}
			return hp, false
		}
		return nil, false
	}
	if err != nil {
		return fmt.Errorf("cassandra %s failed on table %s: %w", rawModel.Operation, rawModel.Table, err), false
	}
	return nil, false
}

func (b *Bulk) executeBatchUnitSafe(ctx context.Context, items []BatchItem) (fatal any, canceled bool) {
	if len(items) == 0 {
		return nil, false
	}
	if !b.acquireRequestSlot(ctx) {
		return nil, b.isShutdownCancellation(ctx.Err())
	}
	defer b.releaseRequestSlot()

	err := b.execBatchUnitWithRetry(ctx, items)
	if err != nil && b.isShutdownCancellation(err) {
		return nil, true
	}

	if b.sinkResponseHandler != nil {
		for _, it := range items {
			raw, ok := it.Model.(*Raw)
			if !ok {
				continue
			}
			if hp := b.invokeSinkHandler(raw, err); hp != nil {
				if hErr, ok := hp.(error); ok && b.isShutdownCancellation(hErr) {
					return nil, true
				}
				return hp, false
			}
		}
		return nil, false
	}
	if err != nil {
		return fmt.Errorf("cassandra batch write failed: %w", err), false
	}
	return nil, false
}

func (b *Bulk) invokeSinkHandler(raw *Raw, opErr error) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	hctx := &SinkResponseHandlerContext{
		Model:     raw,
		Table:     raw.Table,
		Operation: raw.Operation,
		Err:       opErr,
	}
	if opErr == nil {
		b.sinkResponseHandler.OnSuccess(hctx)
		return nil
	}
	if b.metrics != nil {
		b.metrics.sinkHandlerErrorsTotal.Add(1)
	}
	b.sinkResponseHandler.OnError(hctx)
	return nil
}

func (b *Bulk) execSingleWithRetry(ctx context.Context, raw *Raw) error {
	tracer := b.tracer
	if tracer == nil {
		tracer = otel.Tracer("github.com/Trendyol/go-dcp-cassandra")
	}
	_, span := tracer.Start(ctx, "cassandra.write",
		otelTrace.WithAttributes(
			attribute.String("db.cassandra.table", raw.Table),
			attribute.String("db.operation", string(raw.Operation)),
		),
	)
	defer span.End()

	if b.session == nil {
		err := errors.New("cassandra session is nil")
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}

	query, values, err := b.buildQueryAndValuesValidated(raw, true)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		b.recordWriteResult(raw.Table, string(raw.Operation), err, 0)
		return err
	}

	idempotent := raw.isIdempotent()
	started := time.Now()
	err = b.runWithRetry(ctx, idempotent, func(attemptCtx context.Context) error {
		q := b.session.PreparedQuery(query, values...)
		applyIdempotent(q, idempotent)
		return execQueryWithContext(attemptCtx, q)
	})
	b.recordWriteResult(raw.Table, string(raw.Operation), err, time.Since(started))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

func (b *Bulk) execBatchUnitWithRetry(ctx context.Context, items []BatchItem) error {
	tracer := b.tracer
	if tracer == nil {
		tracer = otel.Tracer("github.com/Trendyol/go-dcp-cassandra")
	}
	_, span := tracer.Start(ctx, "cassandra.batch",
		otelTrace.WithAttributes(attribute.Int("batch.items", len(items))),
	)
	defer span.End()

	if b.session == nil {
		err := errors.New("cassandra session is nil")
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return err
	}

	// Determine whether all items share a single non-zero timestamp so we don't mix
	// batch-level USING TIMESTAMP with per-statement USING TIMESTAMP (which Cassandra rejects).
	commonTS, useBatchTS := resolveBatchTimestamp(items)

	type preparedEntry struct {
		raw    *Raw
		query  string
		values []any
	}
	batchIdempotent := true
	entries := make([]preparedEntry, 0, len(items))
	for _, it := range items {
		raw, ok := it.Model.(*Raw)
		if !ok || raw == nil {
			continue
		}
		if !raw.isIdempotent() {
			batchIdempotent = false
		}
		q, vals, err := b.buildQueryAndValuesValidated(raw, !useBatchTS)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			b.recordWriteResult(raw.Table, string(raw.Operation), err, 0)
			return err
		}
		entries = append(entries, preparedEntry{raw: raw, query: q, values: vals})
	}
	if len(entries) == 0 {
		return nil
	}

	started := time.Now()
	err := b.runWithRetry(ctx, batchIdempotent, func(attemptCtx context.Context) error {
		batch := b.session.NewBatch(b.batchType)
		if useBatchTS {
			batch.WithTimestamp(commonTS)
		}
		for _, e := range entries {
			batch.Query(e.query, e.values...)
		}
		if batch.Size() == 0 {
			return nil
		}
		applyIdempotent(batch, batchIdempotent)
		return execBatchWithContext(attemptCtx, batch)
	})
	dur := time.Since(started)
	if b.metrics != nil {
		b.metrics.recordCQLBatch(b.batchType, err != nil)
	}
	for _, e := range entries {
		b.recordWriteResult(e.raw.Table, string(e.raw.Operation), err, dur)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

func resolveBatchTimestamp(items []BatchItem) (int64, bool) {
	var common int64
	hasNonZero := false
	for _, it := range items {
		raw, ok := it.Model.(*Raw)
		if !ok || raw == nil {
			continue
		}
		if raw.Timestamp == 0 {
			if hasNonZero {
				return 0, false
			}
			continue
		}
		if !hasNonZero {
			common = raw.Timestamp
			hasNonZero = true
		} else if raw.Timestamp != common {
			return 0, false
		}
	}
	if !hasNonZero {
		return 0, false
	}
	// Ensure no item had timestamp 0 while another had non-zero.
	for _, it := range items {
		if raw, ok := it.Model.(*Raw); ok && raw != nil && raw.Timestamp == 0 {
			return 0, false
		}
	}
	return common, true
}

func (b *Bulk) runWithRetry(ctx context.Context, idempotent bool, fn func(attemptCtx context.Context) error) error {
	timeout := b.timeout
	if timeout <= 0 {
		timeout = config.DefaultTimeout
	}
	delay := b.retryMinDelay
	if delay <= 0 {
		delay = config.DefaultMinRetryDelay
	}
	maxDelay := b.retryMaxDelay
	if maxDelay <= 0 {
		maxDelay = config.DefaultMaxRetryDelay
	}

	for attempt := 0; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		err := fn(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		if b.isShutdownCancellation(err) || ctx.Err() != nil {
			return err
		}
		if attempt >= b.maxRetries || !isRetryableForStatement(err, idempotent) {
			return err
		}
		if b.metrics != nil {
			b.metrics.retriedWritesTotal.Add(1)
		}
		waitDur := jitteredBackoff(delay)
		logger.Log.Warn(
			"retrying cassandra write",
			"attempt", attempt+1,
			"maxRetries", b.maxRetries,
			"backoff", waitDur,
			"error", config.SanitizeCredentialsInText(err.Error()),
		)
		if !sleepWithContext(ctx, waitDur) {
			return ctx.Err()
		}
		delay = min(delay*2, maxDelay)
	}
}

func (b *Bulk) isShutdownCancellation(err error) bool {
	if err == nil || !errors.Is(err, context.Canceled) {
		return false
	}
	return b.IsStopping() || b.IsClosed() || (b.reqCtx != nil && b.reqCtx.Err() != nil)
}

func (b *Bulk) recordWriteResult(table, op string, err error, dur time.Duration) {
	if b.metrics == nil {
		return
	}
	if err != nil {
		b.metrics.recordWrite(table, op, "error", dur)
		b.metrics.recordErrorClass(classifyCassandraError(err))
		return
	}
	b.metrics.recordWrite(table, op, "success", dur)
}

func (b *Bulk) recordBatchMetrics(dur time.Duration, eventTime time.Time, itemCount int, byteSize int64, failed bool) {
	if b.metric != nil {
		if !eventTime.IsZero() {
			atomic.StoreInt64(&b.metric.ProcessLatencyMs, time.Since(eventTime).Milliseconds())
		}
		atomic.StoreInt64(&b.metric.BulkRequestSize, int64(itemCount))
		atomic.StoreInt64(&b.metric.BulkRequestByteSize, byteSize)
		atomic.StoreInt64(&b.metric.BulkRequestProcessLatencyMs, dur.Milliseconds())
	}
	if b.metrics != nil {
		if failed {
			b.metrics.batchFlushesError.Add(1)
		} else {
			b.metrics.batchFlushesSuccess.Add(1)
		}
		b.metrics.batchDuration.observe(dur.Seconds())
		b.metrics.batchSize.observe(float64(itemCount))
		b.metrics.batchBytes.observe(float64(byteSize))
	}
}

// Legacy direct methods preserved for existing callers and unit tests.
func (b *Bulk) writeUnloggedBatch(ctx context.Context, items []BatchItem) {
	if err := b.execBatchUnitWithRetry(ctx, items); err != nil {
		panic(fmt.Sprintf("Cassandra unlogged batch write failed: %v", err))
	}
}

func (b *Bulk) requestSync(ctx context.Context, item BatchItem) {
	if item.Model == nil {
		return
	}
	rawModel, ok := item.Model.(*Raw)
	if !ok {
		return
	}
	if err := b.execSingleWithRetry(ctx, rawModel); err != nil {
		panic(fmt.Sprintf("Cassandra %s failed on table %s: %v", rawModel.Operation, rawModel.Table, err))
	}
}

func (b *Bulk) insert(raw *Raw) error {
	if b.session == nil {
		return errors.New("cassandra session is nil")
	}
	query, values, err := b.buildQueryAndValuesValidated(&Raw{
		Keyspace:  raw.Keyspace,
		Table:     raw.Table,
		Document:  raw.Document,
		Operation: Insert,
		Timestamp: raw.Timestamp,
		TTL:       raw.TTL,
	}, true)
	if err != nil {
		return err
	}
	return b.session.PreparedQuery(query, values...).Exec()
}

func (b *Bulk) update(raw *Raw) error {
	if b.session == nil {
		return errors.New("cassandra session is nil")
	}
	query, values, err := b.buildQueryAndValuesValidated(&Raw{
		Keyspace:  raw.Keyspace,
		Table:     raw.Table,
		Document:  raw.Document,
		Filter:    raw.Filter,
		Operation: Update,
		Timestamp: raw.Timestamp,
		TTL:       raw.TTL,
	}, true)
	if err != nil {
		return err
	}
	return b.session.PreparedQuery(query, values...).Exec()
}

func (b *Bulk) delete(raw *Raw) error {
	if b.session == nil {
		return errors.New("cassandra session is nil")
	}
	query, values, err := b.buildQueryAndValuesValidated(&Raw{
		Keyspace:  raw.Keyspace,
		Table:     raw.Table,
		Filter:    raw.Filter,
		Operation: Delete,
		Timestamp: raw.Timestamp,
	}, true)
	if err != nil {
		return err
	}
	return b.session.PreparedQuery(query, values...).Exec()
}

func (b *Bulk) resolveTimestamp(eventTime time.Time) int64 {
	switch b.writeTimestamp {
	case writeTimestampEventTime:
		return eventTime.UnixMicro()
	case writeTimestampNow:
		return time.Now().UnixMicro()
	default:
		return 0
	}
}

func estimateSize(model Model) int {
	raw, ok := model.(*Raw)
	if !ok || raw == nil {
		return 0
	}
	size := len(raw.Query)
	for k, v := range raw.Document {
		size += len(k)
		size += estimateValueSize(v)
	}
	for k, v := range raw.Filter {
		size += len(k)
		size += estimateValueSize(v)
	}
	for _, v := range raw.Values {
		size += estimateValueSize(v)
	}
	return size
}

func estimateValueSize(v any) int {
	switch val := v.(type) {
	case string:
		return len(val)
	case []byte:
		return len(val)
	default:
		return 8
	}
}

// PrepareStartRebalancing drains buffered & in-flight writes, commits checkpoints,
// and blocks new legacy AddActions until PrepareEndRebalancing is called.
func (b *Bulk) PrepareStartRebalancing() {
	if b == nil {
		return
	}
	b.drainLegacyFlush()
	if b.pipeline != nil {
		b.pipeline.drain(b, true)
	}
	b.FlushPendingCommit()
	atomic.StoreInt32(&b.isDcpRebalancing, 1)
	b.batchMutex.Lock()
	b.batchMutex.Unlock() //nolint:staticcheck // barrier ensuring any in-progress AddActions finishes
}

// PrepareEndRebalancing resumes accepting actions after a rebalance completes.
func (b *Bulk) PrepareEndRebalancing() {
	if b == nil {
		return
	}
	atomic.StoreInt32(&b.isDcpRebalancing, 0)
}

// GetMetric returns a point-in-time snapshot of the 4 legacy gauge metrics.
func (b *Bulk) GetMetric() *Metric {
	if b == nil || b.metric == nil {
		return &Metric{}
	}
	return &Metric{
		ProcessLatencyMs:            atomic.LoadInt64(&b.metric.ProcessLatencyMs),
		BulkRequestProcessLatencyMs: atomic.LoadInt64(&b.metric.BulkRequestProcessLatencyMs),
		BulkRequestSize:             atomic.LoadInt64(&b.metric.BulkRequestSize),
		BulkRequestByteSize:         atomic.LoadInt64(&b.metric.BulkRequestByteSize),
	}
}

// SnapshotMetrics returns a complete immutable snapshot of all Cassandra connector metrics.
func (b *Bulk) SnapshotMetrics() MetricsSnapshot {
	legacy := b.GetMetric()
	snap := MetricsSnapshot{
		ProcessLatencyMs:            legacy.ProcessLatencyMs,
		BulkRequestProcessLatencyMs: legacy.BulkRequestProcessLatencyMs,
		BulkRequestSize:             legacy.BulkRequestSize,
		BulkRequestByteSize:         legacy.BulkRequestByteSize,
	}
	if b == nil {
		snap.BatchDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.BatchSize = emptyHistogramSnapshot(BatchSizeHistogramBuckets)
		snap.BatchBytes = emptyHistogramSnapshot(BatchBytesHistogramBuckets)
		snap.WriteDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.MapperDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.WritesByTableOp = map[WriteMetricKey]uint64{}
		snap.WriteErrorsByClass = map[string]uint64{}
		return snap
	}
	b.preparedStmtsMutex.RLock()
	snap.PreparedStmtCacheSize = int64(len(b.preparedStmts))
	b.preparedStmtsMutex.RUnlock()

	if b.pipeline != nil {
		snap.InFlightBatches = int64(b.pipeline.inFlightCount())
		snap.PendingAcks = int64(b.pipeline.pendingCount())
		snap.SlotWaitsTotal = b.pipeline.slotWaitTotal.Load()
		snap.KeyConflictWaitsTotal = b.pipeline.keyConflictWaitTotal.Load()
	}

	if b.metrics == nil {
		snap.BatchDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.BatchSize = emptyHistogramSnapshot(BatchSizeHistogramBuckets)
		snap.BatchBytes = emptyHistogramSnapshot(BatchBytesHistogramBuckets)
		snap.WriteDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.MapperDuration = emptyHistogramSnapshot(DurationHistogramBuckets)
		snap.WritesByTableOp = map[WriteMetricKey]uint64{}
		snap.WriteErrorsByClass = map[string]uint64{}
		return snap
	}

	snap.BatchFlushesSuccess = b.metrics.batchFlushesSuccess.Load()
	snap.BatchFlushesError = b.metrics.batchFlushesError.Load()
	snap.BatchDuration = b.metrics.batchDuration.snapshot()
	snap.BatchSize = b.metrics.batchSize.snapshot()
	snap.BatchBytes = b.metrics.batchBytes.snapshot()
	snap.WriteDuration = b.metrics.writeDuration.snapshot()
	snap.MapperDuration = b.metrics.mapperDuration.snapshot()
	snap.WritesByTableOp = b.metrics.snapshotWrites()
	snap.CQLBatchesUnloggedSuccess = b.metrics.cqlBatchesUnloggedSuccess.Load()
	snap.CQLBatchesUnloggedError = b.metrics.cqlBatchesUnloggedError.Load()
	snap.CQLBatchesLoggedSuccess = b.metrics.cqlBatchesLoggedSuccess.Load()
	snap.CQLBatchesLoggedError = b.metrics.cqlBatchesLoggedError.Load()
	snap.RetriedWritesTotal = b.metrics.retriedWritesTotal.Load()
	snap.WriteErrorsByClass = map[string]uint64{
		errClassTimeout:     b.metrics.errTimeout.Load(),
		errClassUnavailable: b.metrics.errUnavailable.Load(),
		errClassOverloaded:  b.metrics.errOverloaded.Load(),
		errClassConnection:  b.metrics.errConnection.Load(),
		errClassInvalid:     b.metrics.errInvalid.Load(),
		errClassOther:       b.metrics.errOther.Load(),
	}
	snap.SkippedEventsTotal = b.metrics.skippedEventsTotal.Load()
	snap.InFlightRequests = b.metrics.inFlightRequests.Load()
	snap.SinkHandlerErrorsTotal = b.metrics.sinkHandlerErrorsTotal.Load()
	return snap
}
