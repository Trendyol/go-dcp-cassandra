package dcpcassandra

import (
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/config"
	"github.com/Trendyol/go-dcp-cassandra/couchbase"
)

type fakeDcp struct {
	startFn      func()
	closeCalled  atomic.Bool
	commitCalled atomic.Int32
	eventHandler models.EventHandler
	collectors   []prometheus.Collector
	metadata     md.Metadata
	readyCh      chan struct{}
}

func (f *fakeDcp) Start() {
	if f.startFn != nil {
		f.startFn()
	}
}

func (f *fakeDcp) Close() {
	f.closeCalled.Store(true)
	for _, col := range f.collectors {
		if c, ok := col.(interface{ Close() }); ok {
			c.Close()
		}
	}
}

func (f *fakeDcp) WaitUntilReady() chan struct{} {
	if f.readyCh == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return f.readyCh
}

func (f *fakeDcp) Commit()                                         { f.commitCalled.Add(1) }
func (f *fakeDcp) GetConfig() *dcpConfig.Dcp                       { return &dcpConfig.Dcp{} }
func (f *fakeDcp) GetClient() dcpCouchbase.Client                  { return nil }
func (f *fakeDcp) GetVersion() *dcpCouchbase.Version               { return nil }
func (f *fakeDcp) SetEventHandler(h models.EventHandler)           { f.eventHandler = h }
func (f *fakeDcp) SetSystemEventHandler(models.SystemEventHandler) {}
func (f *fakeDcp) SetMetadata(m md.Metadata)                       { f.metadata = m }
func (f *fakeDcp) SetMetricCollectors(c ...prometheus.Collector) {
	f.collectors = append(f.collectors, c...)
}

type stubSession struct {
	execFn func(stmt string, values ...any) error
	closed atomic.Bool
}

func (s *stubSession) Query(stmt string, values ...any) cassandra.Query {
	return &stubQuery{s: s, stmt: stmt, values: values}
}

func (s *stubSession) PreparedQuery(stmt string, values ...any) cassandra.Query {
	return &stubQuery{s: s, stmt: stmt, values: values}
}
func (s *stubSession) NewBatch(cassandra.BatchType) cassandra.Batch { return &stubBatch{} }
func (s *stubSession) Close()                                       { s.closed.Store(true) }

type stubQuery struct {
	s      *stubSession
	stmt   string
	values []any
}

func (q *stubQuery) Exec() error {
	if q.s.execFn != nil {
		return q.s.execFn(q.stmt, q.values...)
	}
	return nil
}

type stubBatch struct{}

func (stubBatch) Query(string, ...any) {}
func (stubBatch) WithTimestamp(int64)  {}
func (stubBatch) Size() int            { return 0 }
func (stubBatch) ExecuteBatch() error  { return nil }

func validConnectorCfg() config.Connector {
	return config.Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"localhost:8091"},
			BucketName: "dcp-test",
			Username:   "user",
			Password:   "password",
		},
		Cassandra: config.Cassandra{
			Hosts:               []string{"localhost:9042"},
			Keyspace:            "ks",
			TableName:           "docs",
			ConcurrentRequest:   2,
			MaxInFlightRequests: 8,
			BatchSizeLimit:      100,
			BatchByteSizeLimit:  1024 * 1024,
			BatchTickerDuration: 50 * time.Millisecond,
		},
	}
}

func TestYAMLConfigEnvExpansion(t *testing.T) {
	t.Setenv("TEST_CASS_KEYSPACE", "env_ks")
	t.Setenv("TEST_CASS_CONNS", "6")
	t.Setenv("TEST_CASS_PASS", "s3cr3t")

	yamlBody := `
hosts:
  - localhost:8091
bucketName: dcp-test
cassandra:
  hosts:
    - localhost:9042
  keyspace: ${TEST_CASS_KEYSPACE}
  password: "${TEST_CASS_PASS}"
  numConns: ${TEST_CASS_CONNS}
  localDC: ${UNSET_CASS_VAR}
`
	p := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(p, []byte(yamlBody), 0o600))

	cfg, err := newConnectorConfigFromPath(p)
	require.NoError(t, err)
	assert.Equal(t, "env_ks", cfg.Cassandra.Keyspace)
	assert.Equal(t, "s3cr3t", cfg.Cassandra.Password)
	assert.Equal(t, 6, cfg.Cassandra.NumConns)
	assert.Equal(t, "${UNSET_CASS_VAR}", cfg.Cassandra.LocalDC)

	_, err = newConfig(nil)
	require.Error(t, err)
	var nilCfg *config.Connector
	_, err = newConfig(nilCfg)
	require.Error(t, err)
}

func TestConnector_MapperPrecedenceAndBatchMapper(t *testing.T) {
	cfg := validConnectorCfg()
	cfg.Cassandra.CollectionTableMapping = []config.CollectionTableMapping{{
		Collection:    "_default",
		TableName:     "mapped_tbl",
		FieldMappings: map[string]string{"id": "_key"},
	}}

	// 1. Explicit SetMapper must NOT be overwritten by collectionTableMapping.
	var customCalled atomic.Bool
	var writtenTable string
	sess := &stubSession{
		execFn: func(stmt string, _ ...any) error {
			writtenTable = stmt
			return nil
		},
	}
	fd := &fakeDcp{}
	conn, err := newConnector(cfg, connectorOptions{
		mapper: func(ev couchbase.Event) []cassandra.Model {
			customCalled.Store(true)
			return []cassandra.Model{&cassandra.Raw{
				Table:     "custom_tbl",
				Document:  map[string]any{"id": string(ev.Key)},
				Operation: cassandra.Upsert,
			}}
		},
		mapperSet: true,
		session:   sess,
		newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error) {
			return fd, nil
		},
	})
	require.NoError(t, err)
	c := conn.(*connector)
	require.NoError(t, c.handleBatch(&models.Batch{
		Items: []models.BatchItem{{
			Kind:           models.BatchEventMutation,
			Key:            []byte("k1"),
			Value:          []byte(`{}`),
			CollectionName: "_default",
			EventTime:      time.Now(),
		}},
	}))
	c.bulk.Drain()
	assert.True(t, customCalled.Load())
	assert.Contains(t, writtenTable, "ks.custom_tbl")
	conn.Close()

	// 2. Without SetMapper, collectionTableMapping activates isolated CollectionTableMapper.
	writtenTable = ""
	conn2, err := newConnector(cfg, connectorOptions{
		session: sess,
		newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error) {
			return &fakeDcp{}, nil
		},
	})
	require.NoError(t, err)
	c2 := conn2.(*connector)
	require.NoError(t, c2.handleBatch(&models.Batch{
		Items: []models.BatchItem{{
			Kind:           models.BatchEventMutation,
			Key:            []byte("k2"),
			Value:          []byte(`{}`),
			CollectionName: "_default",
			EventTime:      time.Now(),
		}},
	}))
	c2.bulk.Drain()
	assert.Contains(t, writtenTable, "ks.mapped_tbl")
	conn2.Close()

	// 3. BatchMapper maps a batch in one call (including skipped & trailing items).
	var batchWrites atomic.Int32
	sess3 := &stubSession{execFn: func(string, ...any) error { batchWrites.Add(1); return nil }}
	conn3, err := newConnector(cfg, connectorOptions{
		batchMapper: func(b *models.Batch) [][]cassandra.Model {
			return [][]cassandra.Model{
				{&cassandra.Raw{Table: "bm_tbl", Document: map[string]any{"id": string(b.Items[0].Key)}, Operation: cassandra.Upsert}},
				nil,
				{&cassandra.Raw{Table: "ignored", Document: map[string]any{"id": "extra"}, Operation: cassandra.Upsert}},
			}
		},
		mapperSet: true,
		session:   sess3,
		newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error) {
			return &fakeDcp{}, nil
		},
	})
	require.NoError(t, err)
	c3 := conn3.(*connector)
	require.NoError(t, c3.handleBatch(&models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, Key: []byte("a"), EventTime: time.Now()},
			{Kind: models.BatchEventDeletion, Key: []byte("b"), EventTime: time.Now()},
		},
	}))
	c3.bulk.Drain()
	assert.Equal(t, int32(1), batchWrites.Load())
	assert.Equal(t, uint64(1), c3.bulk.SnapshotMetrics().SkippedEventsTotal)
	conn3.Close()
}

func TestConnector_LifecycleFiniteRebalanceAndBuilder(t *testing.T) {
	// Value-receiver builder immutability + setters.
	b0 := NewConnectorBuilder(validConnectorCfg())
	b1 := b0.SetLogger(slog.Default()).
		SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "test_extra_counter"})).
		SetSession(&stubSession{}).
		SetMetadataFunc(func(dcpCouchbase.Client) md.Metadata { return nil })
	assert.False(t, b0.loggerSet)
	assert.True(t, b1.loggerSet)
	assert.Nil(t, b0.session)
	assert.NotNil(t, b1.session)

	// Nil metadata func return fails cleanly and closes DCP client.
	fdCleanup := &fakeDcp{}
	_, err := newConnector(validConnectorCfg(), connectorOptions{
		session: &stubSession{},
		mdFunc:  func(dcpCouchbase.Client) md.Metadata { return nil },
		newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error) {
			return fdCleanup, nil
		},
	})
	require.Error(t, err)
	assert.True(t, fdCleanup.closeCalled.Load())

	// Unsupported metadata type rejected.
	badMetaCfg := validConnectorCfg()
	badMetaCfg.Dcp.Metadata.Type = "unknown_backend"
	_, err = newConnector(badMetaCfg, connectorOptions{session: &stubSession{}})
	require.Error(t, err)

	// Finite mode Start returns cleanly, drains, and closes idempotently.
	finCfg := validConnectorCfg()
	finCfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	finCfg.Dcp.Checkpoint.Type = "manual"
	sess := &stubSession{}
	fd := &fakeDcp{}
	conn, err := newConnector(finCfg, connectorOptions{
		session: sess,
		newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error) {
			return fd, nil
		},
	})
	require.NoError(t, err)
	assert.NotNil(t, conn.GetBulk())
	assert.Equal(t, sess, conn.GetSession())

	fd.startFn = func() {
		c := conn.(*connector)
		_ = c.handleBatch(&models.Batch{
			Items: []models.BatchItem{
				{Kind: models.BatchEventMutation, Key: []byte("m1"), Value: []byte("v1"), EventTime: time.Now()},
				{Kind: models.BatchEventDeletion, Key: []byte("m2"), EventTime: time.Now()},
				{Kind: models.BatchEventExpiration, Key: []byte("m3"), EventTime: time.Now()},
			},
		})
		// Trigger event handler hooks as go-dcp does on rebalance & finite stream stop.
		fd.eventHandler.BeforeRebalanceStart()
		fd.eventHandler.BeforeRebalanceEnd()
		fd.eventHandler.BeforeStreamStart()
		fd.eventHandler.BeforeStreamStop()
	}

	conn.Start()
	assert.GreaterOrEqual(t, fd.commitCalled.Load(), int32(1))
	assert.True(t, sess.closed.Load())
	// Idempotent Close does not panic.
	conn.Close()
	conn.Close()
}

func TestSimpleDefaultMapper(t *testing.T) {
	m := SimpleDefaultMapper(couchbase.NewMutateEvent([]byte("k1"), []byte(`{"a":1}`), "_default", time.Now(), 1, 0))
	require.Len(t, m, 1)
	raw := m[0].(*cassandra.Raw)
	assert.Equal(t, cassandra.Upsert, raw.Operation)
	assert.Equal(t, "example_table", raw.Table)

	d := SimpleDefaultMapper(couchbase.NewDeleteEvent([]byte("k1"), nil, "_default", time.Now(), 2, 0))
	require.Len(t, d, 1)
	rawDel := d[0].(*cassandra.Raw)
	assert.Equal(t, cassandra.Delete, rawDel.Operation)
	assert.Equal(t, "k1", rawDel.Filter["key"])
}
