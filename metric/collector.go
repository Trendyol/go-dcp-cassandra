package metric

import (
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Trendyol/go-dcp-cassandra/cassandra"
)

// Collector exports Cassandra connector Prometheus metrics without duplicating go-dcp metrics.
type Collector struct {
	bulk *cassandra.Bulk

	// Legacy gauges preserved for backward compatibility.
	processLatency            *prometheus.Desc
	bulkRequestProcessLatency *prometheus.Desc
	bulkRequestSize           *prometheus.Desc
	bulkRequestByteSize       *prometheus.Desc

	// Extended Cassandra sink metrics.
	batchFlushesTotal     *prometheus.Desc
	batchDuration         *prometheus.Desc
	batchSize             *prometheus.Desc
	batchBytes            *prometheus.Desc
	writeTotal            *prometheus.Desc
	writeDuration         *prometheus.Desc
	cqlBatchesTotal       *prometheus.Desc
	retriedWritesTotal    *prometheus.Desc
	writeErrorsTotal      *prometheus.Desc
	mapperDuration        *prometheus.Desc
	skippedEventsTotal    *prometheus.Desc
	inFlightBatches       *prometheus.Desc
	inFlightRequests      *prometheus.Desc
	pendingAcks           *prometheus.Desc
	slotWaitsTotal        *prometheus.Desc
	keyConflictWaitsTotal *prometheus.Desc
	preparedStmtCacheSize *prometheus.Desc
	sinkHandlerErrors     *prometheus.Desc
}

const labelStatus = "status"

func desc(name, help string, labels []string) *prometheus.Desc {
	return prometheus.NewDesc(
		prometheus.BuildFQName(helpers.Name, "cassandra_connector", name),
		help,
		labels,
		nil,
	)
}

func NewMetricCollector(bulk *cassandra.Bulk) *Collector {
	return &Collector{
		bulk: bulk,

		processLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "cassandra_connector_latency_ms", "current"),
			"Cassandra connector latency ms",
			nil,
			nil,
		),
		bulkRequestProcessLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "cassandra_connector_bulk_request_process_latency_ms", "current"),
			"Cassandra connector bulk request process latency ms",
			nil,
			nil,
		),
		bulkRequestSize: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "cassandra_connector_bulk_request_size", "current"),
			"Cassandra connector bulk request size",
			nil,
			nil,
		),
		bulkRequestByteSize: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "cassandra_connector_bulk_request_byte_size", "current"),
			"Cassandra connector bulk request byte size",
			nil,
			nil,
		),

		batchFlushesTotal: desc("batch_flushes_total",
			"Total number of Cassandra batch flushes by status.", []string{labelStatus}),
		batchDuration: desc("batch_duration_seconds",
			"Duration of Cassandra batch flushes in seconds.", nil),
		batchSize: desc("batch_size",
			"Distribution of Cassandra batch sizes in items.", nil),
		batchBytes: desc("batch_bytes",
			"Distribution of estimated Cassandra batch payload bytes.", nil),
		writeTotal: desc("write_total",
			"Total number of Cassandra write executions by table, operation, and status.",
			[]string{"table", "operation", labelStatus}),
		writeDuration: desc("write_duration_seconds",
			"Duration of individual Cassandra write or CQL batch executions in seconds.", nil),
		cqlBatchesTotal: desc("cql_batches_total",
			"Total number of CQL batch statements executed by batch type and status.",
			[]string{"type", labelStatus}),
		retriedWritesTotal: desc("retried_writes_total",
			"Total number of transient Cassandra write retries.", nil),
		writeErrorsTotal: desc("write_errors_total",
			"Total number of Cassandra write errors by error class.", []string{"class"}),
		mapperDuration: desc("mapper_duration_seconds",
			"Duration spent mapping DCP events into Cassandra models in seconds.", nil),
		skippedEventsTotal: desc("skipped_events_total",
			"Total number of DCP events mapped to zero Cassandra operations.", nil),
		inFlightBatches: desc("in_flight_batches",
			"Current number of pipelined Cassandra batches in flight.", nil),
		inFlightRequests: desc("in_flight_requests",
			"Current number of concurrent Cassandra write RPCs in flight.", nil),
		pendingAcks: desc("pending_acks",
			"Current number of completed or in-flight batches awaiting FIFO DCP ack.", nil),
		slotWaitsTotal: desc("slot_waits_total",
			"Total number of times batch submission waited for a free pipeline slot.", nil),
		keyConflictWaitsTotal: desc("key_conflict_waits_total",
			"Total number of times batch submission waited for an in-flight key conflict.", nil),
		preparedStmtCacheSize: desc("prepared_stmt_cache_size",
			"Current number of cached CQL statement templates.", nil),
		sinkHandlerErrors: desc("sink_handler_errors_total",
			"Total number of write errors routed to SinkResponseHandler.OnError.", nil),
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.processLatency
	ch <- c.bulkRequestProcessLatency
	ch <- c.bulkRequestSize
	ch <- c.bulkRequestByteSize
	ch <- c.batchFlushesTotal
	ch <- c.batchDuration
	ch <- c.batchSize
	ch <- c.batchBytes
	ch <- c.writeTotal
	ch <- c.writeDuration
	ch <- c.cqlBatchesTotal
	ch <- c.retriedWritesTotal
	ch <- c.writeErrorsTotal
	ch <- c.mapperDuration
	ch <- c.skippedEventsTotal
	ch <- c.inFlightBatches
	ch <- c.inFlightRequests
	ch <- c.pendingAcks
	ch <- c.slotWaitsTotal
	ch <- c.keyConflictWaitsTotal
	ch <- c.preparedStmtCacheSize
	ch <- c.sinkHandlerErrors
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	snap := c.bulk.SnapshotMetrics()

	ch <- prometheus.MustNewConstMetric(c.processLatency, prometheus.GaugeValue, float64(snap.ProcessLatencyMs))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestProcessLatency, prometheus.GaugeValue, float64(snap.BulkRequestProcessLatencyMs))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestSize, prometheus.GaugeValue, float64(snap.BulkRequestSize))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestByteSize, prometheus.GaugeValue, float64(snap.BulkRequestByteSize))

	ch <- prometheus.MustNewConstMetric(c.batchFlushesTotal, prometheus.CounterValue, float64(snap.BatchFlushesSuccess), "success")
	ch <- prometheus.MustNewConstMetric(c.batchFlushesTotal, prometheus.CounterValue, float64(snap.BatchFlushesError), "error")

	ch <- prometheus.MustNewConstHistogram(c.batchDuration, snap.BatchDuration.Count, snap.BatchDuration.Sum, snap.BatchDuration.Buckets)
	ch <- prometheus.MustNewConstHistogram(c.batchSize, snap.BatchSize.Count, snap.BatchSize.Sum, snap.BatchSize.Buckets)
	ch <- prometheus.MustNewConstHistogram(c.batchBytes, snap.BatchBytes.Count, snap.BatchBytes.Sum, snap.BatchBytes.Buckets)
	ch <- prometheus.MustNewConstHistogram(c.writeDuration, snap.WriteDuration.Count, snap.WriteDuration.Sum, snap.WriteDuration.Buckets)
	ch <- prometheus.MustNewConstHistogram(
		c.mapperDuration, snap.MapperDuration.Count, snap.MapperDuration.Sum, snap.MapperDuration.Buckets,
	)

	for k, v := range snap.WritesByTableOp {
		ch <- prometheus.MustNewConstMetric(c.writeTotal, prometheus.CounterValue, float64(v), k.Table, k.Operation, k.Status)
	}

	ch <- prometheus.MustNewConstMetric(
		c.cqlBatchesTotal, prometheus.CounterValue, float64(snap.CQLBatchesUnloggedSuccess), "unlogged", "success",
	)
	ch <- prometheus.MustNewConstMetric(
		c.cqlBatchesTotal, prometheus.CounterValue, float64(snap.CQLBatchesUnloggedError), "unlogged", "error",
	)
	ch <- prometheus.MustNewConstMetric(
		c.cqlBatchesTotal, prometheus.CounterValue, float64(snap.CQLBatchesLoggedSuccess), "logged", "success",
	)
	ch <- prometheus.MustNewConstMetric(
		c.cqlBatchesTotal, prometheus.CounterValue, float64(snap.CQLBatchesLoggedError), "logged", "error",
	)

	ch <- prometheus.MustNewConstMetric(c.retriedWritesTotal, prometheus.CounterValue, float64(snap.RetriedWritesTotal))
	for _, class := range []string{"timeout", "unavailable", "overloaded", "connection", "invalid", "other"} {
		ch <- prometheus.MustNewConstMetric(c.writeErrorsTotal, prometheus.CounterValue, float64(snap.WriteErrorsByClass[class]), class)
	}

	ch <- prometheus.MustNewConstMetric(c.skippedEventsTotal, prometheus.CounterValue, float64(snap.SkippedEventsTotal))
	ch <- prometheus.MustNewConstMetric(c.inFlightBatches, prometheus.GaugeValue, float64(snap.InFlightBatches))
	ch <- prometheus.MustNewConstMetric(c.inFlightRequests, prometheus.GaugeValue, float64(snap.InFlightRequests))
	ch <- prometheus.MustNewConstMetric(c.pendingAcks, prometheus.GaugeValue, float64(snap.PendingAcks))
	ch <- prometheus.MustNewConstMetric(c.slotWaitsTotal, prometheus.CounterValue, float64(snap.SlotWaitsTotal))
	ch <- prometheus.MustNewConstMetric(c.keyConflictWaitsTotal, prometheus.CounterValue, float64(snap.KeyConflictWaitsTotal))
	ch <- prometheus.MustNewConstMetric(c.preparedStmtCacheSize, prometheus.GaugeValue, float64(snap.PreparedStmtCacheSize))
	ch <- prometheus.MustNewConstMetric(c.sinkHandlerErrors, prometheus.CounterValue, float64(snap.SinkHandlerErrorsTotal))
}

func (c *Collector) Unregister() {
	prometheus.Unregister(c)
}
