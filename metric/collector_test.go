package metric

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/config"
)

type noopSession struct{}

func (noopSession) Query(string, ...any) cassandra.Query         { return noopQuery{} }
func (noopSession) PreparedQuery(string, ...any) cassandra.Query { return noopQuery{} }
func (noopSession) NewBatch(cassandra.BatchType) cassandra.Batch { return noopBatch{} }
func (noopSession) Close()                                       {}

type noopQuery struct{}

func (noopQuery) Exec() error { return nil }

type noopBatch struct{}

func (noopBatch) Query(string, ...any) {}
func (noopBatch) WithTimestamp(int64)  {}
func (noopBatch) Size() int            { return 0 }
func (noopBatch) ExecuteBatch() error  { return nil }

func TestNewMetricCollector_DescribeAndLint(t *testing.T) {
	cfg := &config.Connector{
		Cassandra: config.Cassandra{
			Hosts:             []string{"127.0.0.1:9042"},
			Keyspace:          "ks",
			ConcurrentRequest: 2,
		},
	}
	cfg.ApplyDefaults()
	bulk, err := cassandra.NewBulkWithOptions(cfg, func() {}, cassandra.Options{Session: noopSession{}})
	require.NoError(t, err)
	defer bulk.Close()

	bulk.ProcessBatch(
		2,
		func(i int) (time.Time, string, []cassandra.Model) {
			if i == 0 {
				return time.Now().Add(-5 * time.Millisecond), "k1", []cassandra.Model{
					&cassandra.Raw{
						Table:     "orders",
						Document:  map[string]any{"id": "k1", "val": "hello"},
						Operation: cassandra.Upsert,
					},
				}
			}
			return time.Now(), "k2", nil
		},
		func() {},
		func() {},
	)
	bulk.Drain()
	bulk.RecordMapperDuration(2 * time.Millisecond)
	bulk.RecordSkippedEvents(1)

	collector := NewMetricCollector(bulk)
	require.NotNil(t, collector)

	descCh := make(chan *prometheus.Desc, 64)
	collector.Describe(descCh)
	close(descCh)
	var descs []*prometheus.Desc
	for d := range descCh {
		descs = append(descs, d)
	}
	assert.Len(t, descs, 22)

	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(collector))

	families, err := reg.Gather()
	require.NoError(t, err)
	assert.Len(t, families, 22)

	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}
	assert.True(t, names["cbgo_cassandra_connector_latency_ms_current"])
	assert.True(t, names["cbgo_cassandra_connector_bulk_request_process_latency_ms_current"])
	assert.True(t, names["cbgo_cassandra_connector_bulk_request_size_current"])
	assert.True(t, names["cbgo_cassandra_connector_bulk_request_byte_size_current"])
	assert.True(t, names["cbgo_cassandra_connector_write_total"])
	assert.True(t, names["cbgo_cassandra_connector_batch_flushes_total"])

	problems, err := testutil.CollectAndLint(collector)
	require.NoError(t, err)
	for _, p := range problems {
		// Only the 2 preserved legacy *_ms_current metrics use abbreviated units.
		assert.Contains(t, p.Metric, "_ms_current", "unexpected Prometheus lint issue: %+v", p)
	}
}

func TestNewMetricCollector_ZeroAndNilBulk(t *testing.T) {
	for _, b := range []*cassandra.Bulk{nil, {}} {
		collector := NewMetricCollector(b)
		reg := prometheus.NewRegistry()
		require.NoError(t, reg.Register(collector))
		families, err := reg.Gather()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(families), 21)
		collector.Unregister()
	}
}
