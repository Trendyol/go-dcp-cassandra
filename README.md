# Go DCP Cassandra

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-cassandra/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-cassandra) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-cassandra/badges/coverage.json)](https://github.com/Trendyol/go-dcp-cassandra/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-cassandra.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-cassandra) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-cassandra)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-cassandra)

Stream documents from Couchbase DCP to Apache Cassandra in near real-time with [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once ack-gated checkpoints) and `apache/cassandra-gocql-driver/v2`.

## Features

* **Pipelined concurrent Cassandra writes** (`concurrentRequest: 4`, `maxInFlightRequests: 100`) with strict intra- and cross-batch per-`(keyspace, table, key)` ordering (plus barriers for unkeyed raw CQL) and FIFO offset acknowledgment.
* **Flexible operations & batching**: `Insert`, `Upsert`, `Update`, `Delete`, and `RawQuery` (arbitrary CQL), per-event CQL `unlogged`/`logged` batches (`batchPerEvent: true`) with deduplicated batch timestamps, per-row or default `TTL`, and optional `USING TIMESTAMP` (`event_time` / `now`).
* **Tombstone-safe deletes**: `collectionTableMapping[].primaryKeyFields` restricts `DELETE` / expiration `WHERE` clauses to primary key columns.
* **Resilient retries & isolation**: context-aware exponential backoff with `crypto/rand` jitter for transient Cassandra errors (timeouts, unavailable, overloaded, connection drops), optional `cassandra.SinkResponseHandler` for per-write error isolation, and 15s bounded graceful shutdown (including bounded session close).
* **TLS / mTLS & multi-DC routing**: full CA / client cert/key TLS (`cassandra.ssl.*`), `token_aware` / `round_robin` policies with `localDC` DC-aware routing, `snappy`/`lz4` compression, and CQL identifier validation.
* **Hardened config & flexible mapping**: per-event `SetMapper`, batch-level `SetBatchMapper`, or isolated zero-code `collectionTableMapping` (`scope.collection` > `collection` > `_default`), upfront validation, safe YAML `${ENV_VAR}` scalar expansion, and redacted password/URL logging.
* **Horizontal scaling & observability**: all `go-dcp` membership strategies (`Couchbase`, `KubernetesHa`, `Kubernetes StatefulSet`, `Static`), OpenTelemetry spans (`cassandra.flush`, `cassandra.write`, `cassandra.batch`), and 22 Cassandra-sink Prometheus metrics.

## Benchmarks

**31,591** `travel-sample` JSON docs (`1,145 B` avg, `34.5 MiB` total, `_default._default`), Couchbase `8.0.4` → Cassandra `5.0` (`LOCAL_ONE`, static membership, `TRUNCATE` between runs, Ryzen 9 7945HX 8 vCPU, `Go 1.26.11`, non-`-race`). All rows are 5-run medians.

| Configuration (`prio` / `conc` / `inFlight` / `conns` / `cp`) | Time | Throughput | Speedup vs. `v0.2.0` | Peak Heap |
|:---|:---:|:---:|:---:|:---:|
| Unmodified `v0.2.0` (`low` / `c1` / `100` / `2`) | 1.517s | 20,829 /s | 1.00× | 143.8 MiB |
| Sync legacy settings (`low` / `c1` / `100` / `2` / `manual`) | 1.074s | 29,415 /s | 1.41× | 53.5 MiB |
| Sync high priority (`high` / `c1` / `100` / `2` / `auto`) | 0.934s | 33,826 /s | 1.62× | 82.8 MiB |
| **Default (`high` / `c4` / `100` / `2` / `auto`)** | **0.836s** | **37,809 /s** | **1.82×** | **192.8 MiB** |
| Tuned (`high` / `c4` / `200` / `4` / `auto`) | **0.728s** | **43,372 /s** | **2.08×** | **190.6 MiB** |

> Sync mode cuts peak heap by **63%** (`53.5 MiB` vs. `143.8 MiB`) by replacing per-row goroutine spawning with a bounded ordered worker pool; default pipelining (`c4`) is **1.82× faster** (`37,809 /s`) and tuned connection/in-flight settings reach **43,372 /s** (**2.08×**) while preserving per-key ordering and ack-after-write durability.

## Quick Start

```go
package main

import (
	dcpcassandra "github.com/Trendyol/go-dcp-cassandra"
	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/couchbase"
)

func mapper(ev couchbase.Event) []cassandra.Model {
	if ev.IsMutated {
		return []cassandra.Model{&cassandra.Raw{
			Table:     "documents",
			Document:  map[string]any{"id": string(ev.Key), "data": string(ev.Value)},
			Operation: cassandra.Upsert,
			ID:        string(ev.Key),
		}}
	}
	if ev.IsDeleted || ev.IsExpired {
		return []cassandra.Model{&cassandra.Raw{
			Table:     "documents",
			Filter:    map[string]any{"id": string(ev.Key)},
			Operation: cassandra.Delete,
			ID:        string(ev.Key),
		}}
	}
	return nil
}

func main() {
	c, err := dcpcassandra.NewConnectorBuilder("config.yml").
		SetMapper(mapper). // omit to use collectionTableMapping
		Build()
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Example: [Simple](example/simple/main.go) ([config.yml](example/simple/config.yml))

**Builder options:** `SetMapper` · `SetBatchMapper` · `SetSinkResponseHandler` · `SetSession` · `SetMetadata` / `SetMetadataFunc` · `SetLogger` · `SetMetricCollectors` (plus `connector.GetBulk()`, `connector.GetSession()`, and `connector.GetDcpClient()`).

> Use `cassandra.Raw{Operation: cassandra.RawQuery, Query: "UPDATE ks.counters SET n = n + 1 WHERE id = ?", Values: []any{"k"}}` for arbitrary CQL statements (raw queries are not retried on ambiguous transport/timeout errors unless `Idempotent: true` is set). Implement `cassandra.SinkResponseHandler` (`OnSuccess`, `OnError`, optional `OnInit`/`Close`) to isolate per-write failures without stalling valid writes in the same batch (panic inside `OnError` to abort without acking).

## Configuration

### Parallel batch mapping

```yaml
dcp:
  batch:
    parallel:
      enabled: true
      workers: 0
```

Disabled by default. Zero selects GOMAXPROCS (up to 1024); one keeps sequential mapping.
`SetMapper` callbacks can overlap even for the same key. Use independent, concurrency-safe
mappers and return owned results. The connector passes results to the sink in input order
and retains the existing acknowledgment policy. Mapping buffers one batch of results;
measure CPU and memory before enabling it for lightweight workloads.
`SetBatchMapper` still receives one whole batch. Use `models.MapBatch(batch, 0, fn)` or
`batch.ForEachParallel(0, fn)` there to opt into the configured limit.

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` scalar expansion. Checkpointing uses `go-dcp`'s default `checkpoint.type: "auto"` (`checkpoint.interval: 60s`) gated on `batch.Ack()`; set `checkpoint.type: "manual"` to commit synchronously after every flushed batch. Unset `dcp.config.priority` defaults to `"high"`.

### Cassandra (`cassandra.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `hosts` / `port` | []string / int | required / `9042` | Cassandra contact points and optional default port. |
| `keyspace` / `tableName` | string | required / `""` | Target keyspace and optional default table name (validated CQL identifiers). |
| `username` / `password` | string | | Cassandra credentials (`password` redacted in logs; omitted if empty). |
| `consistency` / `serialConsistency` | string | `QUORUM` / `""` | Write consistency (`ANY`, `ONE`, `TWO`, `THREE`, `QUORUM`, `ALL`, `LOCAL_QUORUM`, `EACH_QUORUM`, `LOCAL_ONE`) and optional LWT consistency (`SERIAL`, `LOCAL_SERIAL`). |
| `hostSelectionPolicy` / `localDC` | string | `token_aware` / `""` | `token_aware` or `round_robin`; setting `localDC` enables DC-aware routing. |
| `compressor` | string | `""` | Optional protocol compression (`snappy` or `lz4`). |
| `ssl` | object | | `enable`, `caPath`, `certPath`, `keyPath`, `serverName`, `insecureSkipVerify` (TLS 1.2+ minimum). |
| `timeout` / `connectTimeout` / `keepAlive` | duration | `10s` / `5s` / `30s` | Per-attempt query timeout, initial dial timeout, and TCP keepalive. |
| `numConns` / `maxPreparedStmts` / `pageSize` | int | `2` / `1000` / `5000` | Connections per host (`1..128`), prepared statement cache size, and default page size. |
| `protoVersion` / `disableInitialHostLookup` | int / bool | `0` / `false` | Optional CQL protocol version (`1..5`) and peer discovery toggle for NATed/Docker clusters. |
| `batchSizeLimit` / `batchByteSizeLimit` | int | `2000` / `10485760` | Max items (`1..1,000,000`) and estimated bytes (up to `1 GiB`) per DCP micro-batch. |
| `batchTickerDuration` | duration | `1s` | Max wait before flushing a partial micro-batch. |
| `concurrentRequest` | int | `4` | Max pipelined batch flushes in flight (`1..256`; `1` = synchronous). |
| `maxInFlightRequests` | int | `100` | Max concurrent Cassandra write RPCs across all in-flight batches (`1..10,000`). |
| `batchPerEvent` / `batchType` | bool / string | `false` / `unlogged` | Group multi-row actions from one DCP event into a single CQL `unlogged` or `logged` batch. |
| `writeTimestamp` | string | `none` | `none`, `event_time` (DCP event µs), or `now` (wall-clock µs). |
| `defaultTTL` | duration | `0` | Default row TTL (`USING TTL ?`) applied when a mapping/model omits `ttl`. |
| `retryPolicy` | object | `3` / `100ms` / `1s` | `numRetries` (`-1` disables; max `100`), `minRetryDelay`, and `maxRetryDelay` (exponential backoff with `crypto/rand` jitter). |
| `collectionTableMapping` | []object | | Entries with `collection` (`scope.collection`, `collection`, or `_default`), `tableName`, `fieldMappings` (`_key`, `documentData`, or dot-path JSON fields), optional `primaryKeyFields` (tombstone-safe deletes), and `ttl`. |

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics` alongside 22 Cassandra-sink metrics (`cbgo_cassandra_connector_*`):

<details>
<summary>Show all 22 connector metrics</summary>

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `cbgo_cassandra_connector_latency_ms_current` | Gauge | — | Latest event-to-completion latency (ms). |
| `cbgo_cassandra_connector_bulk_request_process_latency_ms_current` | Gauge | — | Latest batch flush duration (ms). |
| `cbgo_cassandra_connector_bulk_request_size_current` | Gauge | — | Items in the latest batch flushed to Cassandra. |
| `cbgo_cassandra_connector_bulk_request_byte_size_current` | Gauge | — | Estimated payload bytes in the latest batch. |
| `cbgo_cassandra_connector_batch_flushes_total` | Counter | `status` | Completed batch flushes (`success`, `error`). |
| `cbgo_cassandra_connector_batch_duration_seconds` | Histogram | — | Batch flush duration (s). |
| `cbgo_cassandra_connector_batch_size` | Histogram | — | Batch item count distribution. |
| `cbgo_cassandra_connector_batch_bytes` | Histogram | — | Estimated batch payload size distribution (bytes). |
| `cbgo_cassandra_connector_write_total` | Counter | `table`, `operation`, `status` | Executed writes (max 1000 `(table, operation)` pairs, `__other__` overflow). |
| `cbgo_cassandra_connector_write_duration_seconds` | Histogram | — | Individual Cassandra write or CQL batch duration (s). |
| `cbgo_cassandra_connector_cql_batches_total` | Counter | `type`, `status` | Executed CQL batches (`unlogged`/`logged`, `success`/`error`). |
| `cbgo_cassandra_connector_retried_writes_total` | Counter | — | Transient Cassandra write retries. |
| `cbgo_cassandra_connector_write_errors_total` | Counter | `class` | Write errors by class (`timeout`, `unavailable`, `overloaded`, `connection`, `invalid`, `other`). |
| `cbgo_cassandra_connector_mapper_duration_seconds` | Histogram | — | Micro-batch mapper execution duration (s). |
| `cbgo_cassandra_connector_skipped_events_total` | Counter | — | DCP events mapped to zero Cassandra operations. |
| `cbgo_cassandra_connector_in_flight_batches` | Gauge | — | Current pipelined batches in flight. |
| `cbgo_cassandra_connector_in_flight_requests` | Gauge | — | Current concurrent Cassandra RPCs in flight. |
| `cbgo_cassandra_connector_pending_acks` | Gauge | — | Current FIFO DCP ack queue depth. |
| `cbgo_cassandra_connector_slot_waits_total` | Counter | — | Pipeline waits for a free batch slot. |
| `cbgo_cassandra_connector_key_conflict_waits_total` | Counter | — | Pipeline waits on an in-flight key conflict. |
| `cbgo_cassandra_connector_prepared_stmt_cache_size` | Gauge | — | Cached CQL statement template count. |
| `cbgo_cassandra_connector_sink_handler_errors_total` | Counter | — | Write errors routed to `SinkResponseHandler.OnError`. |

</details>

## Development

```bash
make test              # Unit tests with -race
make lint              # golangci-lint v2.15.0 (root + test/integration)
make build-examples    # Build example modules
make compose           # Start Couchbase 8.0.4 + Cassandra 5.0
make test-integration  # Live E2E tests with -race
make compose-down      # Stop and remove containers/volumes
```

## Security · License

See [SECURITY.md](SECURITY.md). Released under the MIT License.
