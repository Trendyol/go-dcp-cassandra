package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validTestConnector() *Connector {
	cfg := &Connector{
		Cassandra: Cassandra{
			Hosts:    []string{"cassandra://u:cass-secret@127.0.0.1:9042"},
			Keyspace: "test_ks",
			Username: "cassandra",
			Password: "cass-password",
		},
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"couchbase://src:cb-secret@127.0.0.1:8091"},
			Username:   "src",
			Password:   "dcp-password",
			BucketName: "dcp-test",
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func TestCassandra_SetDefaults(t *testing.T) {
	tests := []struct {
		name           string
		consistency    string
		expectedResult string
	}{
		{name: "Empty consistency defaults to QUORUM", consistency: "", expectedResult: "QUORUM"},
		{name: "Whitespace consistency defaults to QUORUM", consistency: "   ", expectedResult: "QUORUM"},
		{name: "Valid consistency remains unchanged", consistency: "ONE", expectedResult: "ONE"},
		{name: "Case insensitive consistency works", consistency: "local_quorum", expectedResult: "LOCAL_QUORUM"},
		{name: "Invalid consistency defaults to QUORUM", consistency: "INVALID", expectedResult: "QUORUM"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := Cassandra{Consistency: tt.consistency}
			c.setDefaults()
			assert.Equal(t, tt.expectedResult, c.Consistency)
		})
	}
}

func TestCassandra_SetDefaults_BatchAndConnectionAndRetry(t *testing.T) {
	var nilCfg *Connector
	nilCfg.ApplyDefaults()

	cfg := Connector{}
	cfg.ApplyDefaults()

	assert.Equal(t, DefaultBatchSizeLimit, cfg.Cassandra.BatchSizeLimit)
	assert.Equal(t, DefaultBatchByteSizeLimit, cfg.Cassandra.BatchByteSizeLimit)
	assert.Equal(t, DefaultBatchTickerDuration, cfg.Cassandra.BatchTickerDuration)
	assert.Equal(t, DefaultMaxInFlightRequests, cfg.Cassandra.MaxInFlightRequests)
	assert.Equal(t, DefaultConcurrentRequest, cfg.Cassandra.ConcurrentRequest)
	assert.Equal(t, DefaultTimeout, cfg.Cassandra.Timeout)
	assert.Equal(t, DefaultConnectTimeout, cfg.Cassandra.ConnectTimeout)
	assert.Equal(t, DefaultKeepAlive, cfg.Cassandra.KeepAlive)
	assert.Equal(t, DefaultNumConns, cfg.Cassandra.NumConns)
	assert.Equal(t, DefaultMaxPreparedStmts, cfg.Cassandra.MaxPreparedStmts)
	assert.Equal(t, DefaultPageSize, cfg.Cassandra.PageSize)
	assert.Equal(t, DefaultNumRetries, cfg.Cassandra.RetryPolicy.NumRetries)
	assert.Equal(t, DefaultMinRetryDelay, cfg.Cassandra.RetryPolicy.MinRetryDelay)
	assert.Equal(t, DefaultMaxRetryDelay, cfg.Cassandra.RetryPolicy.MaxRetryDelay)
	assert.Equal(t, DefaultBatchType, cfg.Cassandra.BatchType)
	assert.False(t, cfg.Cassandra.BatchPerEvent)
	assert.Equal(t, dcpConfig.DcpPriorityHigh, cfg.Dcp.Dcp.Config.Priority)
	assert.Equal(t, "auto", cfg.Dcp.Checkpoint.Type)
	assert.Equal(t, time.Duration(0), cfg.Dcp.Checkpoint.Interval)
}

func TestCassandra_SetDefaults_WriteTimestampAndHostSelectionPolicy(t *testing.T) {
	tsTests := []struct {
		input    string
		expected string
	}{
		{"", "none"},
		{"invalid", "none"},
		{"none", "none"},
		{"event_time", "event_time"},
		{"now", "now"},
		{"  NOW  ", "now"},
	}
	for _, tt := range tsTests {
		c := Cassandra{WriteTimestamp: tt.input}
		c.setDefaults()
		assert.Equal(t, tt.expected, c.WriteTimestamp, "input: %q", tt.input)
	}

	hsTests := []struct {
		input    string
		expected string
	}{
		{"", "token_aware"},
		{"invalid", "token_aware"},
		{"token_aware", "token_aware"},
		{"round_robin", "round_robin"},
		{"  ROUND_ROBIN  ", "round_robin"},
	}
	for _, tt := range hsTests {
		c := Cassandra{HostSelectionPolicy: tt.input}
		c.setDefaults()
		assert.Equal(t, tt.expected, c.HostSelectionPolicy, "input: %q", tt.input)
	}
}

func TestCassandra_SetDefaults_PreservesCustomValues(t *testing.T) {
	cfg := Connector{
		Cassandra: Cassandra{
			NumConns:            5,
			Timeout:             25 * time.Second,
			ConnectTimeout:      10 * time.Second,
			MaxPreparedStmts:    2000,
			BatchTickerDuration: 5 * time.Second,
			ConcurrentRequest:   8,
			BatchType:           "logged",
			RetryPolicy: RetryPolicy{
				NumRetries:    -1,
				MinRetryDelay: 50 * time.Millisecond,
				MaxRetryDelay: 2 * time.Second,
			},
		},
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{Type: " MANUAL "},
			Dcp:        dcpConfig.ExternalDcp{Config: dcpConfig.ExternalDcpConfig{Priority: "low"}},
		},
	}

	cfg.ApplyDefaults()

	assert.Equal(t, 5, cfg.Cassandra.NumConns)
	assert.Equal(t, 25*time.Second, cfg.Cassandra.Timeout)
	assert.Equal(t, 10*time.Second, cfg.Cassandra.ConnectTimeout)
	assert.Equal(t, 2000, cfg.Cassandra.MaxPreparedStmts)
	assert.Equal(t, 5*time.Second, cfg.Cassandra.BatchTickerDuration)
	assert.Equal(t, 8, cfg.Cassandra.ConcurrentRequest)
	assert.Equal(t, "logged", cfg.Cassandra.BatchType)
	assert.Equal(t, -1, cfg.Cassandra.RetryPolicy.NumRetries)
	assert.Equal(t, 50*time.Millisecond, cfg.Cassandra.RetryPolicy.MinRetryDelay)
	assert.Equal(t, 2*time.Second, cfg.Cassandra.RetryPolicy.MaxRetryDelay)
	assert.Equal(t, "manual", cfg.Dcp.Checkpoint.Type)
	assert.Equal(t, "low", cfg.Dcp.Dcp.Config.Priority)
}

func TestValidate_Errors(t *testing.T) {
	var nilConnector *Connector
	require.Error(t, nilConnector.Validate())
	var nilCass *Cassandra
	require.Error(t, nilCass.ValidateConnection())
	require.Error(t, nilCass.ValidateRuntime())

	cases := []struct {
		name    string
		mutate  func(*Connector)
		wantErr string
	}{
		{
			name:    "invalid checkpoint type",
			mutate:  func(c *Connector) { c.Dcp.Checkpoint.Type = "invalid" },
			wantErr: "checkpoint.type",
		},
		{
			name:    "empty hosts",
			mutate:  func(c *Connector) { c.Cassandra.Hosts = nil },
			wantErr: "cassandra.hosts",
		},
		{
			name:    "blank host entry",
			mutate:  func(c *Connector) { c.Cassandra.Hosts = []string{"  "} },
			wantErr: "cassandra.hosts[0]",
		},
		{
			name:    "invalid keyspace",
			mutate:  func(c *Connector) { c.Cassandra.Keyspace = "bad; DROP KEYSPACE" },
			wantErr: "cassandra.keyspace",
		},
		{
			name:    "invalid tableName",
			mutate:  func(c *Connector) { c.Cassandra.TableName = "123bad" },
			wantErr: "cassandra.tableName",
		},
		{
			name:    "invalid port",
			mutate:  func(c *Connector) { c.Cassandra.Port = 70000 },
			wantErr: "cassandra.port",
		},
		{
			name:    "invalid protoVersion",
			mutate:  func(c *Connector) { c.Cassandra.ProtoVersion = 9 },
			wantErr: "cassandra.protoVersion",
		},
		{
			name:    "invalid numConns",
			mutate:  func(c *Connector) { c.Cassandra.NumConns = 500 },
			wantErr: "cassandra.numConns",
		},
		{
			name:    "negative timeout",
			mutate:  func(c *Connector) { c.Cassandra.Timeout = -time.Second },
			wantErr: "cassandra.timeout",
		},
		{
			name:    "negative connectTimeout",
			mutate:  func(c *Connector) { c.Cassandra.ConnectTimeout = -time.Second },
			wantErr: "cassandra.connectTimeout",
		},
		{
			name:    "negative keepAlive",
			mutate:  func(c *Connector) { c.Cassandra.KeepAlive = -time.Second },
			wantErr: "cassandra.keepAlive",
		},
		{
			name:    "invalid compressor",
			mutate:  func(c *Connector) { c.Cassandra.Compressor = "gzip" },
			wantErr: "cassandra.compressor",
		},
		{
			name:    "invalid serialConsistency",
			mutate:  func(c *Connector) { c.Cassandra.SerialConsistency = "QUORUM" },
			wantErr: "cassandra.serialConsistency",
		},
		{
			name:    "half mTLS config",
			mutate:  func(c *Connector) { c.Cassandra.SSL.CertPath = "/tmp/cert.pem" },
			wantErr: "certPath and keyPath",
		},
		{
			name:    "batchSizeLimit too high",
			mutate:  func(c *Connector) { c.Cassandra.BatchSizeLimit = maxBatchSizeLimit + 1 },
			wantErr: "batchSizeLimit",
		},
		{
			name:    "batchByteSizeLimit too high",
			mutate:  func(c *Connector) { c.Cassandra.BatchByteSizeLimit = maxBatchByteSize + 1 },
			wantErr: "batchByteSizeLimit",
		},
		{
			name:    "non-positive batchTickerDuration",
			mutate:  func(c *Connector) { c.Cassandra.BatchTickerDuration = 0 },
			wantErr: "batchTickerDuration",
		},
		{
			name:    "maxInFlightRequests too high",
			mutate:  func(c *Connector) { c.Cassandra.MaxInFlightRequests = maxMaxInFlightRequests + 1 },
			wantErr: "maxInFlightRequests",
		},
		{
			name:    "concurrentRequest too high",
			mutate:  func(c *Connector) { c.Cassandra.ConcurrentRequest = maxConcurrentRequest + 1 },
			wantErr: "concurrentRequest",
		},
		{
			name:    "negative defaultTTL",
			mutate:  func(c *Connector) { c.Cassandra.DefaultTTL = -time.Second },
			wantErr: "defaultTTL",
		},
		{
			name:    "invalid batchType",
			mutate:  func(c *Connector) { c.Cassandra.BatchType = "counter" },
			wantErr: "batchType",
		},
		{
			name:    "invalid numRetries",
			mutate:  func(c *Connector) { c.Cassandra.RetryPolicy.NumRetries = -2 },
			wantErr: "numRetries",
		},
		{
			name:    "negative minRetryDelay",
			mutate:  func(c *Connector) { c.Cassandra.RetryPolicy.MinRetryDelay = -time.Millisecond },
			wantErr: "minRetryDelay",
		},
		{
			name:    "negative maxRetryDelay",
			mutate:  func(c *Connector) { c.Cassandra.RetryPolicy.MaxRetryDelay = -time.Millisecond },
			wantErr: "maxRetryDelay",
		},
		{
			name: "minRetryDelay > maxRetryDelay",
			mutate: func(c *Connector) {
				c.Cassandra.RetryPolicy.MinRetryDelay = 5 * time.Second
				c.Cassandra.RetryPolicy.MaxRetryDelay = time.Second
			},
			wantErr: "cannot exceed maxRetryDelay",
		},
		{
			name: "invalid mapping table",
			mutate: func(c *Connector) {
				c.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
					TableName:     "bad table",
					FieldMappings: map[string]string{"id": "_key"},
				}}
			},
			wantErr: "tableName",
		},
		{
			name: "empty fieldMappings",
			mutate: func(c *Connector) {
				c.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
					TableName: "orders",
				}}
			},
			wantErr: "fieldMappings cannot be empty",
		},
		{
			name: "negative mapping TTL",
			mutate: func(c *Connector) {
				c.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
					TableName:     "orders",
					FieldMappings: map[string]string{"id": "_key"},
					TTL:           -time.Second,
				}}
			},
			wantErr: "ttl cannot be negative",
		},
		{
			name: "invalid column identifier",
			mutate: func(c *Connector) {
				c.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
					TableName:     "orders",
					FieldMappings: map[string]string{"bad-col": "_key"},
				}}
			},
			wantErr: "must be a valid CQL identifier",
		},
		{
			name: "primaryKeyField missing from fieldMappings",
			mutate: func(c *Connector) {
				c.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
					TableName:        "orders",
					PrimaryKeyFields: []string{"id", "nonexistent"},
					FieldMappings:    map[string]string{"id": "_key", "status": "status"},
				}}
			},
			wantErr: "nonexistent",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConnector()
			tc.mutate(cfg)
			err := cfg.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestValidate_ValidWithMappings(t *testing.T) {
	cfg := validTestConnector()
	cfg.Cassandra.Compressor = "lz4"
	cfg.Cassandra.SerialConsistency = "LOCAL_SERIAL"
	cfg.Cassandra.CollectionTableMapping = []CollectionTableMapping{
		{
			Collection:       "orders",
			TableName:        "orders_table",
			PrimaryKeyFields: []string{"id", "partition_id"},
			FieldMappings:    map[string]string{"id": "_key", "partition_id": "partId", "status": "status"},
			TTL:              time.Hour,
		},
	}
	require.NoError(t, cfg.Validate())
}

func TestCloneAndRedaction(t *testing.T) {
	var nilCfg *Connector
	assert.Nil(t, nilCfg.Clone())

	orig := validTestConnector()
	orig.Cassandra.CollectionTableMapping = []CollectionTableMapping{{
		Collection:       "orders",
		TableName:        "orders_tbl",
		PrimaryKeyFields: []string{"id"},
		FieldMappings:    map[string]string{"id": "_key"},
	}}
	cp := orig.Clone()
	cp.Cassandra.Hosts[0] = "mutated"
	cp.Cassandra.CollectionTableMapping[0].FieldMappings["id"] = "mutated"
	cp.Cassandra.CollectionTableMapping[0].PrimaryKeyFields[0] = "mutated"
	cp.Dcp.Hosts[0] = "mutated"

	assert.NotEqual(t, "mutated", orig.Cassandra.Hosts[0])
	assert.Equal(t, "_key", orig.Cassandra.CollectionTableMapping[0].FieldMappings["id"])
	assert.Equal(t, "id", orig.Cassandra.CollectionTableMapping[0].PrimaryKeyFields[0])
	assert.NotEqual(t, "mutated", orig.Dcp.Hosts[0])

	rawJSON, err := json.Marshal(orig)
	require.NoError(t, err)
	s := string(rawJSON)
	assert.NotContains(t, s, "cass-password")
	assert.NotContains(t, s, "dcp-password")
	assert.NotContains(t, s, "cass-secret")
	assert.NotContains(t, s, "cb-secret")
	assert.Contains(t, s, redactedValue)

	assert.NotContains(t, orig.String(), "cass-password")
	assert.NotContains(t, orig.Cassandra.String(), "cass-password")
	assert.NotContains(t, orig.LogValue().String(), "dcp-password")
	assert.NotContains(t, orig.Cassandra.LogValue().String(), "cass-password")

	assert.Equal(t, "", SanitizeCredentialsInText(""))
	assert.Equal(t, "plain text", SanitizeCredentialsInText("plain text"))
	sanitized := SanitizeCredentialsInText(`dial error (couchbase://alice:s3cr3t@10.0.0.1:8091/bucket), http://tok@host/x;`)
	assert.False(t, strings.Contains(sanitized, "s3cr3t"))
	assert.False(t, strings.Contains(sanitized, "tok@"))
	assert.Contains(t, sanitized, "alice:"+redactedValue+"@10.0.0.1:8091/bucket")
	assert.Contains(t, sanitized, "http://"+redactedValue+"@host/x")
}
