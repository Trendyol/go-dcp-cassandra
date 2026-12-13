package integration

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"

	dcpcassandra "github.com/Trendyol/go-dcp-cassandra"
	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/config"
	"github.com/Trendyol/go-dcp-cassandra/couchbase"
	"github.com/Trendyol/go-dcp-cassandra/metric"
)

func TestCassandraTravelSampleBackfillAndMetrics(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)
	recreateTable(t, sess, integrationKeyspace, "travel_docs", "id text PRIMARY KEY, data text")

	cfg := baseConnectorConfig("dcp-test", "grp-travel-backfill", integrationKeyspace, true)
	cfg.Cassandra.CollectionTableMapping = []config.CollectionTableMapping{
		{
			Collection:       "_default",
			TableName:        "travel_docs",
			PrimaryKeyFields: []string{"id"},
			FieldMappings: map[string]string{
				"id":   "_key",
				"data": "documentData",
			},
		},
	}

	conn, err := dcpcassandra.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("build connector: %v", err)
	}
	defer conn.Close()

	go conn.Start()

	waitForCondition(t, 2*time.Minute, "all 31591 travel-sample rows in Cassandra", func() bool {
		return countRows(t, sess, integrationKeyspace, "travel_docs") >= travelSampleExpectedDocs
	})

	got := countRows(t, sess, integrationKeyspace, "travel_docs")
	if got != travelSampleExpectedDocs {
		t.Fatalf("row count = %d, want %d", got, travelSampleExpectedDocs)
	}

	var sampleData string
	if err := sess.Query(
		"SELECT data FROM dcp_integration.travel_docs WHERE id = ?", "airline_10",
	).Scan(&sampleData); err != nil {
		t.Fatalf("spot-check airline_10 failed: %v", err)
	}
	if len(sampleData) == 0 {
		t.Fatal("expected non-empty document payload for airline_10")
	}

	// Verify all 22 Prometheus metric families gather cleanly with live data.
	reg := prometheus.NewRegistry()
	collector := metric.NewMetricCollector(conn.GetBulk())
	if err := reg.Register(collector); err != nil {
		t.Fatalf("register metric collector: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	if len(families) != 22 {
		t.Fatalf("metric family count = %d, want 22", len(families))
	}
	snap := conn.GetBulk().SnapshotMetrics()
	if snap.BatchFlushesSuccess == 0 || snap.BulkRequestByteSize <= 0 {
		t.Fatalf("expected non-zero batch flush metrics, got flushes=%d bytes=%d",
			snap.BatchFlushesSuccess, snap.BulkRequestByteSize)
	}
}

func TestLiveMutationsHotKeyOrderingDeleteExpireBatchPerEventTTLAndMultiCollection(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)
	recreateTable(t, sess, integrationKeyspace, "live_default", "id text PRIMARY KEY, status text, data text")
	recreateTable(t, sess, integrationKeyspace, "shop_orders", "id text PRIMARY KEY, status text, data text")
	recreateTable(t, sess, integrationKeyspace, "audit_mirror", "id text PRIMARY KEY, status text")
	recreateTable(t, sess, integrationKeyspace, "raw_counters", "id text PRIMARY KEY, cnt counter")

	flushBucket(t, "live-test")
	agent := openKVAgent(t, "live-test")

	// Part 1: Multi-collection routing, TTL, PrimaryKeyFields delete/expire, and hot-key ordering (writeTimestamp: none).
	cfg := baseConnectorConfig("live-test", "grp-live-mut", integrationKeyspace, true)
	cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
		{Name: "_default", Collections: []string{"_default"}},
		{Name: "shop", Collections: []string{"orders"}},
	}
	cfg.Cassandra.WriteTimestamp = "none"
	cfg.Cassandra.BatchSizeLimit = 100
	cfg.Cassandra.BatchTickerDuration = 150 * time.Millisecond
	cfg.Cassandra.CollectionTableMapping = []config.CollectionTableMapping{
		{
			Collection:       "_default",
			TableName:        "live_default",
			PrimaryKeyFields: []string{"id"},
			FieldMappings:    map[string]string{"id": "_key", "status": "status", "data": "documentData"},
		},
		{
			Collection:       "shop.orders",
			TableName:        "shop_orders",
			PrimaryKeyFields: []string{"id"},
			FieldMappings:    map[string]string{"id": "_key", "status": "status", "data": "documentData"},
			TTL:              10 * time.Minute,
		},
	}

	conn, err := dcpcassandra.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("build live connector: %v", err)
	}
	defer conn.Close()
	go conn.Start()

	// Rapid hot-key mutations + delete + recreate within the same second.
	for i := range 20 {
		kvUpsert(t, agent, "_default", "_default", "hot-key",
			fmt.Appendf(nil, `{"status":"v%d"}`, i), 0)
	}
	kvDelete(t, agent, "_default", "_default", "hot-key")
	kvUpsert(t, agent, "_default", "_default", "hot-key", []byte(`{"status":"final"}`), 0)

	// Delete & Expiration cases.
	kvUpsert(t, agent, "_default", "_default", "del-key", []byte(`{"status":"temp"}`), 0)
	kvUpsert(t, agent, "_default", "_default", "exp-key", []byte(`{"status":"ephemeral"}`), 2)

	// Scoped collection doc with TTL.
	kvUpsert(t, agent, "shop", "orders", "ord-1", []byte(`{"status":"paid"}`), 0)

	waitForCondition(t, 30*time.Second, "hot-key final + ord-1 + del-key present", func() bool {
		var hotStatus, ordStatus, delStatus string
		var ordTTL int
		if err := sess.Query("SELECT status FROM dcp_integration.live_default WHERE id = ?", "hot-key").Scan(&hotStatus); err != nil {
			return false
		}
		if err := sess.Query("SELECT status, TTL(status) FROM dcp_integration.shop_orders WHERE id = ?", "ord-1").Scan(&ordStatus, &ordTTL); err != nil {
			return false
		}
		if err := sess.Query("SELECT status FROM dcp_integration.live_default WHERE id = ?", "del-key").Scan(&delStatus); err != nil {
			return false
		}
		return hotStatus == "final" && ordStatus == "paid" && ordTTL > 0 && delStatus == "temp"
	})

	// Delete del-key and trigger Couchbase lazy expiration on exp-key.
	kvDelete(t, agent, "_default", "_default", "del-key")
	time.Sleep(3 * time.Second)
	kvTouchRead(t, agent, "_default", "_default", "exp-key")
	waitForCondition(t, 30*time.Second, "del-key and exp-key deleted from Cassandra", func() bool {
		kvTouchRead(t, agent, "_default", "_default", "exp-key")
		var s string
		errDel := sess.Query("SELECT status FROM dcp_integration.live_default WHERE id = ?", "del-key").Scan(&s)
		errExp := sess.Query("SELECT status FROM dcp_integration.live_default WHERE id = ?", "exp-key").Scan(&s)
		return errDel != nil && errExp != nil
	})
	conn.Close()

	// Part 2: BatchMapper + batchPerEvent: true + writeTimestamp: event_time + RawQuery counter.
	flushBucket(t, "live-test")
	for i := range 15 {
		kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("bpe-%d", i),
			fmt.Appendf(nil, `{"status":"ok-%d"}`, i), 0)
	}

	bpeCfg := baseConnectorConfig("live-test", "grp-live-bpe", integrationKeyspace, true)
	bpeCfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	bpeCfg.Cassandra.BatchPerEvent = true
	bpeCfg.Cassandra.WriteTimestamp = "event_time"
	bpeCfg.Cassandra.BatchSizeLimit = 50

	bpeConn, err := dcpcassandra.NewConnectorBuilder(bpeCfg).
		SetBatchMapper(func(b *models.Batch) [][]cassandra.Model {
			out := make([][]cassandra.Model, len(b.Items))
			for i, it := range b.Items {
				if it.Kind != models.BatchEventMutation {
					continue
				}
				k := string(it.Key)
				out[i] = []cassandra.Model{
					&cassandra.Raw{
						Table:     "live_default",
						Document:  map[string]any{"id": k, "status": "bpe", "data": string(it.Value)},
						Operation: cassandra.Upsert,
						ID:        k,
					},
					&cassandra.Raw{
						Table:     "audit_mirror",
						Document:  map[string]any{"id": k, "status": "bpe"},
						Operation: cassandra.Upsert,
						ID:        k,
					},
				}
			}
			return out
		}).
		Build()
	if err != nil {
		t.Fatalf("build bpe connector: %v", err)
	}
	bpeConn.Start()
	bpeConn.Close()

	if got := countRows(t, sess, integrationKeyspace, "audit_mirror"); got != 15 {
		t.Fatalf("audit_mirror count = %d, want 15 (batchPerEvent + writeTimestamp)", got)
	}

	// Verify RawQuery counter execution in finite mode.
	rawCfg := baseConnectorConfig("live-test", "grp-live-raw", integrationKeyspace, true)
	rawCfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	rawConn, err := dcpcassandra.NewConnectorBuilder(rawCfg).
		SetMapper(func(ev couchbase.Event) []cassandra.Model {
			if !ev.IsMutated {
				return nil
			}
			return []cassandra.Model{&cassandra.Raw{
				Operation: cassandra.RawQuery,
				Query:     "UPDATE dcp_integration.raw_counters SET cnt = cnt + 1 WHERE id = ?",
				Values:    []any{"total"},
			}}
		}).
		Build()
	if err != nil {
		t.Fatalf("build raw connector: %v", err)
	}
	rawConn.Start()
	rawConn.Close()

	var cnt int64
	if err := sess.Query("SELECT cnt FROM dcp_integration.raw_counters WHERE id = ?", "total").Scan(&cnt); err != nil {
		t.Fatalf("read raw counter: %v", err)
	}
	if cnt != 15 {
		t.Fatalf("raw counter = %d, want 15", cnt)
	}
}

type isolatingSinkHandler struct {
	successes atomic.Int32
	errors    atomic.Int32
}

func (h *isolatingSinkHandler) OnSuccess(*cassandra.SinkResponseHandlerContext) { h.successes.Add(1) }
func (h *isolatingSinkHandler) OnError(*cassandra.SinkResponseHandlerContext)   { h.errors.Add(1) }

func TestSinkResponseHandlerErrorIsolation(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)
	recreateTable(t, sess, integrationKeyspace, "isolated_docs", "id text PRIMARY KEY, data text")

	flushBucket(t, "live-test")
	agent := openKVAgent(t, "live-test")
	for i := range 10 {
		kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("good-%d", i), []byte(`{"ok":true}`), 0)
	}
	for i := range 3 {
		kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("poison-%d", i), []byte(`{"ok":false}`), 0)
	}

	handler := &isolatingSinkHandler{}
	cfg := baseConnectorConfig("live-test", "grp-sink-isolation", integrationKeyspace, true)
	cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	cfg.Cassandra.RetryPolicy.NumRetries = 0

	conn, err := dcpcassandra.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(handler).
		SetMapper(func(ev couchbase.Event) []cassandra.Model {
			if !ev.IsMutated {
				return nil
			}
			k := string(ev.Key)
			tbl := "isolated_docs"
			if len(k) >= 6 && k[:6] == "poison" {
				tbl = "nonexistent_table_xyz"
			}
			return []cassandra.Model{&cassandra.Raw{
				Table:     tbl,
				Document:  map[string]any{"id": k, "data": string(ev.Value)},
				Operation: cassandra.Upsert,
				ID:        k,
			}}
		}).
		Build()
	if err != nil {
		t.Fatalf("build isolation connector: %v", err)
	}
	conn.Start()
	conn.Close()

	if got := countRows(t, sess, integrationKeyspace, "isolated_docs"); got != 10 {
		t.Fatalf("isolated_docs rows = %d, want 10", got)
	}
	if handler.successes.Load() != 10 || handler.errors.Load() != 3 {
		t.Fatalf("handler counts = (%d ok, %d err), want (10, 3)", handler.successes.Load(), handler.errors.Load())
	}
	if got := conn.GetBulk().SnapshotMetrics().SinkHandlerErrorsTotal; got != 3 {
		t.Fatalf("SinkHandlerErrorsTotal = %d, want 3", got)
	}
}

func TestFiniteModeAndCheckpointResumeAutoAndManual(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)

	for _, cpMode := range []string{"auto", "manual"} {
		t.Run(cpMode, func(t *testing.T) {
			table := "resume_" + cpMode
			recreateTable(t, sess, integrationKeyspace, table, "id text PRIMARY KEY, data text")
			flushBucket(t, "live-test")
			flushBucket(t, "checkpoint-bucket-name")

			agent := openKVAgent(t, "live-test")
			for i := range 40 {
				kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("p1-%d", i), []byte(`{"phase":1}`), 0)
			}

			group := "grp-resume-" + cpMode
			runPhase := func() int32 {
				var seen atomic.Int32
				cfg := baseConnectorConfig("live-test", group, integrationKeyspace, false)
				cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
				cfg.Dcp.Checkpoint.Type = cpMode
				if cpMode == "auto" {
					cfg.Dcp.Checkpoint.Interval = time.Second
				}
				conn, err := dcpcassandra.NewConnectorBuilder(cfg).
					SetMapper(func(ev couchbase.Event) []cassandra.Model {
						if !ev.IsMutated {
							return nil
						}
						seen.Add(1)
						return []cassandra.Model{&cassandra.Raw{
							Table:     table,
							Document:  map[string]any{"id": string(ev.Key), "data": string(ev.Value)},
							Operation: cassandra.Upsert,
							ID:        string(ev.Key),
						}}
					}).
					Build()
				if err != nil {
					t.Fatalf("build %s connector: %v", cpMode, err)
				}
				conn.Start()
				conn.Close()
				return seen.Load()
			}

			if n1 := runPhase(); n1 != 40 {
				t.Fatalf("%s phase 1 mapped %d, want 40", cpMode, n1)
			}
			if got := countRows(t, sess, integrationKeyspace, table); got != 40 {
				t.Fatalf("%s phase 1 rows = %d, want 40", cpMode, got)
			}

			for i := range 20 {
				kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("p2-%d", i), []byte(`{"phase":2}`), 0)
			}

			if n2 := runPhase(); n2 != 20 {
				t.Fatalf("%s phase 2 mapped %d (expected checkpoint resume without replay), want 20", cpMode, n2)
			}
			if got := countRows(t, sess, integrationKeyspace, table); got != 60 {
				t.Fatalf("%s phase 2 rows = %d, want 60", cpMode, got)
			}
		})
	}
}

func TestTwoPodCouchbaseMembershipRebalance(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)
	recreateTable(t, sess, integrationKeyspace, "rebalance_docs", "id text PRIMARY KEY, data text")
	flushBucket(t, "checkpoint-bucket-name")

	makePod := func(memberID string) dcpcassandra.Connector {
		cfg := baseConnectorConfig("dcp-test", "grp-two-pod-rebal", integrationKeyspace, false)
		cfg.Dcp.Dcp.Group.Membership.Type = dcpConfig.MembershipTypeCouchbase
		cfg.Dcp.Dcp.Group.Membership.RebalanceDelay = 2 * time.Second
		cfg.Dcp.Dcp.Group.Membership.Config = map[string]string{
			"bucket":             "checkpoint-bucket-name",
			"scope":              "_default",
			"collection":         "_default",
			"heartbeatInterval":  "1s",
			"heartbeatTolerance": "3s",
			"monitorInterval":    "1s",
		}
		_ = memberID
		cfg.Cassandra.CollectionTableMapping = []config.CollectionTableMapping{{
			Collection:       "_default",
			TableName:        "rebalance_docs",
			PrimaryKeyFields: []string{"id"},
			FieldMappings:    map[string]string{"id": "_key", "data": "documentData"},
		}}
		c, err := dcpcassandra.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("build rebalance pod: %v", err)
		}
		return c
	}

	pod1 := makePod("pod1")
	pod2 := makePod("pod2")
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pod1.Start() }()
	go func() { defer wg.Done(); pod2.Start() }()

	// Wait until partial progress is made, then stop pod2 to trigger rebalance takeover by pod1.
	waitForCondition(t, 45*time.Second, "partial writes before rebalance", func() bool {
		return countRows(t, sess, integrationKeyspace, "rebalance_docs") > 500
	})
	pod2.Close()

	waitForCondition(t, 2*time.Minute, "all 31591 docs after rebalance takeover", func() bool {
		return countRows(t, sess, integrationKeyspace, "rebalance_docs") >= travelSampleExpectedDocs
	})
	pod1.Close()
	wg.Wait()

	if got := countRows(t, sess, integrationKeyspace, "rebalance_docs"); got != travelSampleExpectedDocs {
		t.Fatalf("rebalance_docs = %d, want %d", got, travelSampleExpectedDocs)
	}
}

func TestBoundedShutdownWhenCassandraStalls(t *testing.T) {
	sess := waitForCassandra(t)
	defer sess.Close()
	ensureKeyspace(t, sess, integrationKeyspace)
	recreateTable(t, sess, integrationKeyspace, "stall_docs", "id text PRIMARY KEY, data text")

	flushBucket(t, "live-test")
	agent := openKVAgent(t, "live-test")
	kvUpsert(t, agent, "_default", "_default", "warm", []byte(`{"v":0}`), 0)

	proxy := newStallableTCPProxy(t, cassandraHost())

	cfg := baseConnectorConfig("live-test", "grp-stall-shutdown", integrationKeyspace, true)
	cfg.Cassandra.Hosts = []string{proxy.addr()}
	cfg.Cassandra.Timeout = 60 * time.Second
	cfg.Cassandra.BatchSizeLimit = 10
	cfg.Cassandra.BatchTickerDuration = 100 * time.Millisecond
	cfg.Cassandra.CollectionTableMapping = []config.CollectionTableMapping{{
		Collection:       "_default",
		TableName:        "stall_docs",
		PrimaryKeyFields: []string{"id"},
		FieldMappings:    map[string]string{"id": "_key", "data": "documentData"},
	}}

	conn, err := dcpcassandra.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("build stall connector: %v", err)
	}
	started := make(chan struct{})
	go func() {
		close(started)
		conn.Start()
	}()
	<-started

	waitForCondition(t, 30*time.Second, "warmup row written through proxy", func() bool {
		return countRows(t, sess, integrationKeyspace, "stall_docs") >= 1
	})

	// Freeze proxy, then inject new docs so Cassandra writes stall in flight.
	proxy.stall()
	for i := range 20 {
		kvUpsert(t, agent, "_default", "_default", fmt.Sprintf("stalled-%d", i), []byte(`{"v":1}`), 0)
	}
	time.Sleep(500 * time.Millisecond)

	closeStart := time.Now()
	closeDone := make(chan struct{})
	go func() {
		conn.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
		elapsed := time.Since(closeStart)
		t.Logf("bounded shutdown completed in %v", elapsed)
		if elapsed > 25*time.Second {
			t.Fatalf("shutdown took %v, expected <= 25s", elapsed)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close() hung past 30s bounded shutdown timeout")
	}
}
