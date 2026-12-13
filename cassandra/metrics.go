package cassandra

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxWriteMetricKeys = 1000
	otherMetricLabel   = "__other__"
)

var (
	// DurationHistogramBuckets defines Prometheus latency buckets in seconds for Cassandra batches/writes.
	DurationHistogramBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	// BatchSizeHistogramBuckets defines Prometheus buckets for Cassandra batch item counts.
	BatchSizeHistogramBuckets = []float64{1, 10, 50, 100, 250, 500, 1000, 2000, 5000, 10000}
	// BatchBytesHistogramBuckets defines Prometheus buckets for estimated Cassandra batch byte sizes.
	BatchBytesHistogramBuckets = []float64{1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864}
)

// HistogramSnapshot holds an immutable point-in-time snapshot of a fixed-bucket histogram.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Sum     float64
	Count   uint64
}

type fixedHistogram struct {
	bounds []float64
	counts []atomic.Uint64
	sum    atomic.Uint64 // math.Float64bits
	count  atomic.Uint64
	sumMu  sync.Mutex
}

func newFixedHistogram(bounds []float64) fixedHistogram {
	return fixedHistogram{
		bounds: bounds,
		counts: make([]atomic.Uint64, len(bounds)),
	}
}

func (h *fixedHistogram) observe(v float64) {
	if math.IsNaN(v) || v < 0 {
		v = 0
	}
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i].Add(1)
		}
	}
	h.count.Add(1)
	h.sumMu.Lock()
	cur := math.Float64frombits(h.sum.Load())
	h.sum.Store(math.Float64bits(cur + v))
	h.sumMu.Unlock()
}

func (h *fixedHistogram) snapshot() HistogramSnapshot {
	buckets := make(map[float64]uint64, len(h.bounds))
	for i, b := range h.bounds {
		buckets[b] = h.counts[i].Load()
	}
	return HistogramSnapshot{
		Buckets: buckets,
		Count:   h.count.Load(),
		Sum:     math.Float64frombits(h.sum.Load()),
	}
}

func emptyHistogramSnapshot(bounds []float64) HistogramSnapshot {
	buckets := make(map[float64]uint64, len(bounds))
	for _, b := range bounds {
		buckets[b] = 0
	}
	return HistogramSnapshot{Buckets: buckets}
}

// WriteMetricKey identifies a (table, operation, status) counter series.
type WriteMetricKey struct {
	Table     string
	Operation string
	Status    string
}

// MetricsSnapshot is an immutable snapshot of all Cassandra connector metrics.
type MetricsSnapshot struct {
	ProcessLatencyMs            int64
	BulkRequestProcessLatencyMs int64
	BulkRequestSize             int64
	BulkRequestByteSize         int64

	BatchFlushesSuccess uint64
	BatchFlushesError   uint64

	BatchDuration  HistogramSnapshot
	BatchSize      HistogramSnapshot
	BatchBytes     HistogramSnapshot
	WriteDuration  HistogramSnapshot
	MapperDuration HistogramSnapshot

	WritesByTableOp map[WriteMetricKey]uint64

	CQLBatchesUnloggedSuccess uint64
	CQLBatchesUnloggedError   uint64
	CQLBatchesLoggedSuccess   uint64
	CQLBatchesLoggedError     uint64

	RetriedWritesTotal     uint64
	WriteErrorsByClass     map[string]uint64
	SkippedEventsTotal     uint64
	InFlightBatches        int64
	InFlightRequests       int64
	PendingAcks            int64
	SlotWaitsTotal         uint64
	KeyConflictWaitsTotal  uint64
	PreparedStmtCacheSize  int64
	SinkHandlerErrorsTotal uint64
}

type bulkMetrics struct {
	batchDuration  fixedHistogram
	batchSize      fixedHistogram
	batchBytes     fixedHistogram
	writeDuration  fixedHistogram
	mapperDuration fixedHistogram

	batchFlushesSuccess atomic.Uint64
	batchFlushesError   atomic.Uint64

	cqlBatchesUnloggedSuccess atomic.Uint64
	cqlBatchesUnloggedError   atomic.Uint64
	cqlBatchesLoggedSuccess   atomic.Uint64
	cqlBatchesLoggedError     atomic.Uint64

	retriedWritesTotal     atomic.Uint64
	skippedEventsTotal     atomic.Uint64
	inFlightRequests       atomic.Int64
	sinkHandlerErrorsTotal atomic.Uint64

	errTimeout     atomic.Uint64
	errUnavailable atomic.Uint64
	errOverloaded  atomic.Uint64
	errConnection  atomic.Uint64
	errInvalid     atomic.Uint64
	errOther       atomic.Uint64

	writesMu      sync.Mutex
	writesByKey   map[WriteMetricKey]uint64
	distinctPairs map[string]struct{}
}

func newBulkMetrics() *bulkMetrics {
	return &bulkMetrics{
		batchDuration:  newFixedHistogram(DurationHistogramBuckets),
		batchSize:      newFixedHistogram(BatchSizeHistogramBuckets),
		batchBytes:     newFixedHistogram(BatchBytesHistogramBuckets),
		writeDuration:  newFixedHistogram(DurationHistogramBuckets),
		mapperDuration: newFixedHistogram(DurationHistogramBuckets),
		writesByKey:    make(map[WriteMetricKey]uint64, 16),
		distinctPairs:  make(map[string]struct{}, 16),
	}
}

func (m *bulkMetrics) recordWrite(table, op, status string, dur time.Duration) {
	if m == nil {
		return
	}
	m.writeDuration.observe(dur.Seconds())
	if table == "" {
		table = "_raw"
	}
	if op == "" {
		op = string(Upsert)
	}
	pair := table + "\x00" + op

	m.writesMu.Lock()
	if _, ok := m.distinctPairs[pair]; !ok {
		if len(m.distinctPairs) >= maxWriteMetricKeys {
			table = otherMetricLabel
			op = otherMetricLabel
		} else {
			m.distinctPairs[pair] = struct{}{}
		}
	}
	key := WriteMetricKey{Table: table, Operation: op, Status: status}
	m.writesByKey[key]++
	m.writesMu.Unlock()
}

func (m *bulkMetrics) recordErrorClass(class string) {
	if m == nil {
		return
	}
	switch class {
	case errClassTimeout:
		m.errTimeout.Add(1)
	case errClassUnavailable:
		m.errUnavailable.Add(1)
	case errClassOverloaded:
		m.errOverloaded.Add(1)
	case errClassConnection:
		m.errConnection.Add(1)
	case errClassInvalid:
		m.errInvalid.Add(1)
	default:
		m.errOther.Add(1)
	}
}

func (m *bulkMetrics) recordCQLBatch(batchType BatchType, failed bool) {
	if m == nil {
		return
	}
	if batchType == LoggedBatch {
		if failed {
			m.cqlBatchesLoggedError.Add(1)
		} else {
			m.cqlBatchesLoggedSuccess.Add(1)
		}
		return
	}
	if failed {
		m.cqlBatchesUnloggedError.Add(1)
	} else {
		m.cqlBatchesUnloggedSuccess.Add(1)
	}
}

func (m *bulkMetrics) snapshotWrites() map[WriteMetricKey]uint64 {
	m.writesMu.Lock()
	defer m.writesMu.Unlock()
	out := make(map[WriteMetricKey]uint64, len(m.writesByKey))
	for k, v := range m.writesByKey {
		out[k] = v
	}
	return out
}
