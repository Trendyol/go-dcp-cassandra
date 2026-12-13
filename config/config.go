package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
)

const (
	DefaultBatchSizeLimit      = 2000
	DefaultBatchByteSizeLimit  = 10 * 1024 * 1024 // 10 MiB
	DefaultBatchTickerDuration = time.Second
	DefaultMaxInFlightRequests = 100
	DefaultConcurrentRequest   = 4
	DefaultTimeout             = 10 * time.Second
	DefaultConnectTimeout      = 5 * time.Second
	DefaultKeepAlive           = 30 * time.Second
	DefaultNumConns            = 2
	DefaultMaxPreparedStmts    = 1000
	DefaultPageSize            = 5000
	DefaultNumRetries          = 3
	DefaultMinRetryDelay       = 100 * time.Millisecond
	DefaultMaxRetryDelay       = time.Second
	DefaultConsistency         = "QUORUM"
	DefaultHostSelectionPolicy = "token_aware"
	DefaultWriteTimestamp      = "none"
	DefaultBatchType           = "unlogged"

	minBatchSizeLimit      = 1
	maxBatchSizeLimit      = 1_000_000
	maxBatchByteSize       = 1 << 30 // 1 GiB
	minConcurrentRequest   = 1
	maxConcurrentRequest   = 256
	minMaxInFlightRequests = 1
	maxMaxInFlightRequests = 10_000
	maxNumConnsLimit       = 128
	maxNumRetriesLimit     = 100
	defaultDCPPriority     = dcpConfig.DcpPriorityHigh

	redactedValue = "*****"
)

// CollectionTableMapping defines how a Couchbase collection maps to a Cassandra table.
type CollectionTableMapping struct {
	FieldMappings    map[string]string `yaml:"fieldMappings" json:"fieldMappings,omitempty"`
	PrimaryKeyFields []string          `yaml:"primaryKeyFields,omitempty" json:"primaryKeyFields,omitempty"`
	Collection       string            `yaml:"collection" json:"collection,omitempty"`
	TableName        string            `yaml:"tableName" json:"tableName,omitempty"`
	TTL              time.Duration     `yaml:"ttl,omitempty" json:"ttl,omitempty"`
}

// SSLConfig configures TLS and optional mutual TLS for Cassandra connections.
type SSLConfig struct {
	CertPath           string `yaml:"certPath" json:"certPath,omitempty"`
	KeyPath            string `yaml:"keyPath" json:"keyPath,omitempty"`
	CaPath             string `yaml:"caPath" json:"caPath,omitempty"`
	ServerName         string `yaml:"serverName,omitempty" json:"serverName,omitempty"`
	Enable             bool   `yaml:"enable" json:"enable,omitempty"`
	InsecureSkipVerify bool   `yaml:"insecureSkipVerify" json:"insecureSkipVerify,omitempty"`
}

// RetryPolicy configures driver and application-level retry behavior for transient Cassandra errors.
type RetryPolicy struct {
	NumRetries    int           `yaml:"numRetries" json:"numRetries,omitempty"`
	MinRetryDelay time.Duration `yaml:"minRetryDelay" json:"minRetryDelay,omitempty"`
	MaxRetryDelay time.Duration `yaml:"maxRetryDelay" json:"maxRetryDelay,omitempty"`
}

// Cassandra configures the target Cassandra cluster, batching, ordering, and mapping behavior.
type Cassandra struct {
	Username                 string                   `yaml:"username" json:"username,omitempty"`
	Password                 string                   `yaml:"password" json:"password,omitempty"`
	Keyspace                 string                   `yaml:"keyspace" json:"keyspace,omitempty"`
	Compressor               string                   `yaml:"compressor" json:"compressor,omitempty"`
	SerialConsistency        string                   `yaml:"serialConsistency" json:"serialConsistency,omitempty"`
	Consistency              string                   `yaml:"consistency" json:"consistency,omitempty"`
	TableName                string                   `yaml:"tableName" json:"tableName,omitempty"`
	LocalDC                  string                   `yaml:"localDC,omitempty" json:"localDC,omitempty"`
	HostSelectionPolicy      string                   `yaml:"hostSelectionPolicy" json:"hostSelectionPolicy,omitempty"`
	WriteTimestamp           string                   `yaml:"writeTimestamp" json:"writeTimestamp,omitempty"`
	BatchType                string                   `yaml:"batchType,omitempty" json:"batchType,omitempty"`
	SSL                      SSLConfig                `yaml:"ssl" json:"ssl"`
	CollectionTableMapping   []CollectionTableMapping `yaml:"collectionTableMapping,omitempty" json:"collectionTableMapping,omitempty"`
	Hosts                    []string                 `yaml:"hosts" json:"hosts,omitempty"`
	RetryPolicy              RetryPolicy              `yaml:"retryPolicy" json:"retryPolicy"`
	KeepAlive                time.Duration            `yaml:"keepAlive" json:"keepAlive,omitempty"`
	Timeout                  time.Duration            `yaml:"timeout" json:"timeout,omitempty"`
	ConnectTimeout           time.Duration            `yaml:"connectTimeout" json:"connectTimeout,omitempty"`
	BatchTickerDuration      time.Duration            `yaml:"batchTickerDuration" json:"batchTickerDuration,omitempty"`
	DefaultTTL               time.Duration            `yaml:"defaultTTL,omitempty" json:"defaultTTL,omitempty"`
	Port                     int                      `yaml:"port,omitempty" json:"port,omitempty"`
	ProtoVersion             int                      `yaml:"protoVersion,omitempty" json:"protoVersion,omitempty"`
	NumConns                 int                      `yaml:"numConns" json:"numConns,omitempty"`
	MaxPreparedStmts         int                      `yaml:"maxPreparedStmts" json:"maxPreparedStmts,omitempty"`
	MaxRoutingKeyInfo        int                      `yaml:"maxRoutingKeyInfo" json:"maxRoutingKeyInfo,omitempty"`
	PageSize                 int                      `yaml:"pageSize" json:"pageSize,omitempty"`
	BatchSizeLimit           int                      `yaml:"batchSizeLimit" json:"batchSizeLimit,omitempty"`
	BatchByteSizeLimit       int                      `yaml:"batchByteSizeLimit" json:"batchByteSizeLimit,omitempty"`
	MaxInFlightRequests      int                      `yaml:"maxInFlightRequests" json:"maxInFlightRequests,omitempty"`
	ConcurrentRequest        int                      `yaml:"concurrentRequest,omitempty" json:"concurrentRequest,omitempty"`
	BatchPerEvent            bool                     `yaml:"batchPerEvent" json:"batchPerEvent,omitempty"`
	DisableInitialHostLookup bool                     `yaml:"disableInitialHostLookup,omitempty" json:"disableInitialHostLookup,omitempty"`
}

// Connector holds the full Couchbase DCP + Cassandra connector configuration.
type Connector struct {
	Dcp       dcpConfig.Dcp `yaml:",inline" mapstructure:",squash" json:"dcp"`
	Cassandra Cassandra     `yaml:"cassandra" mapstructure:"cassandra" json:"cassandra"`
}

// NormalizeCheckpointType normalizes dcp.checkpoint.type, defaulting empty values to "auto".
func NormalizeCheckpointType(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	switch normalized {
	case "", "auto":
		return "auto", nil
	case "manual":
		return "manual", nil
	default:
		return "", fmt.Errorf("invalid dcp.checkpoint.type %q: expected \"auto\" or \"manual\"", raw)
	}
}

// IsValidCQLIdentifier verifies that s is a safe unquoted CQL identifier (letters, digits, underscore).
func IsValidCQLIdentifier(s string) bool {
	if s == "" || len(s) > 256 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func (c *Cassandra) setDefaults() {
	c.setConsistencyDefault()
	c.setBatchDefaults()
	c.setConnectionDefaults()
	c.setRetryDefaults()
}

func (c *Cassandra) setConsistencyDefault() {
	consistency := strings.TrimSpace(strings.ToUpper(c.Consistency))
	if !isValidConsistency(consistency) {
		c.Consistency = DefaultConsistency
	} else {
		c.Consistency = consistency
	}
	if sc := strings.TrimSpace(strings.ToUpper(c.SerialConsistency)); sc != "" {
		c.SerialConsistency = sc
	}
	c.Compressor = strings.TrimSpace(strings.ToLower(c.Compressor))
	c.LocalDC = strings.TrimSpace(c.LocalDC)
}

func isValidConsistency(consistency string) bool {
	switch consistency {
	case "ANY", "ONE", "TWO", "THREE", "QUORUM", "ALL", "LOCAL_QUORUM", "EACH_QUORUM", "LOCAL_ONE":
		return true
	default:
		return false
	}
}

func (c *Cassandra) setBatchDefaults() {
	if c.BatchSizeLimit <= 0 {
		c.BatchSizeLimit = DefaultBatchSizeLimit
	}
	if c.BatchByteSizeLimit <= 0 {
		c.BatchByteSizeLimit = DefaultBatchByteSizeLimit
	}
	if c.BatchTickerDuration <= 0 {
		c.BatchTickerDuration = DefaultBatchTickerDuration
	}
	if c.MaxInFlightRequests <= 0 {
		c.MaxInFlightRequests = DefaultMaxInFlightRequests
	}
	if c.ConcurrentRequest <= 0 {
		c.ConcurrentRequest = DefaultConcurrentRequest
	}

	hostSelectionPolicy := strings.TrimSpace(strings.ToLower(c.HostSelectionPolicy))
	if hostSelectionPolicy != "round_robin" && hostSelectionPolicy != "token_aware" {
		c.HostSelectionPolicy = DefaultHostSelectionPolicy
	} else {
		c.HostSelectionPolicy = hostSelectionPolicy
	}

	writeTimestamp := strings.TrimSpace(strings.ToLower(c.WriteTimestamp))
	if writeTimestamp != "none" && writeTimestamp != "event_time" && writeTimestamp != "now" {
		c.WriteTimestamp = DefaultWriteTimestamp
	} else {
		c.WriteTimestamp = writeTimestamp
	}

	batchType := strings.TrimSpace(strings.ToLower(c.BatchType))
	if batchType == "" {
		c.BatchType = DefaultBatchType
	} else {
		c.BatchType = batchType
	}
}

func (c *Cassandra) setConnectionDefaults() {
	if c.NumConns <= 0 {
		c.NumConns = DefaultNumConns
	}
	if c.Timeout <= 0 {
		c.Timeout = DefaultTimeout
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	if c.KeepAlive <= 0 {
		c.KeepAlive = DefaultKeepAlive
	}
	if c.MaxPreparedStmts <= 0 {
		c.MaxPreparedStmts = DefaultMaxPreparedStmts
	}
	if c.PageSize <= 0 {
		c.PageSize = DefaultPageSize
	}
}

func (c *Cassandra) setRetryDefaults() {
	if c.RetryPolicy.NumRetries == 0 {
		c.RetryPolicy.NumRetries = DefaultNumRetries
	}
	if c.RetryPolicy.MinRetryDelay <= 0 {
		c.RetryPolicy.MinRetryDelay = DefaultMinRetryDelay
	}
	if c.RetryPolicy.MaxRetryDelay <= 0 {
		c.RetryPolicy.MaxRetryDelay = DefaultMaxRetryDelay
	}
}

// ApplyDefaults populates missing Cassandra and DCP defaults without overriding caller values.
func (c *Connector) ApplyDefaults() {
	if c == nil {
		return
	}
	c.Cassandra.setDefaults()
	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = defaultDCPPriority
	}
	if cpType, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err == nil {
		c.Dcp.Checkpoint.Type = cpType
	}
}

// Validate validates both connection settings and runtime batch/mapping settings.
func (c *Connector) Validate() error {
	if c == nil {
		return errors.New("connector config cannot be nil")
	}
	if _, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return err
	}
	if err := c.Cassandra.ValidateConnection(); err != nil {
		return err
	}
	return c.Cassandra.ValidateRuntime()
}

// ValidateConnection checks Cassandra cluster hosts, keyspace, TLS, and protocol settings.
func (c *Cassandra) ValidateConnection() error {
	if c == nil {
		return errors.New("cassandra config cannot be nil")
	}
	if len(c.Hosts) == 0 {
		return errors.New("cassandra.hosts must contain at least one host")
	}
	for i, h := range c.Hosts {
		if strings.TrimSpace(h) == "" {
			return fmt.Errorf("cassandra.hosts[%d] cannot be empty", i)
		}
	}
	if !IsValidCQLIdentifier(c.Keyspace) {
		return fmt.Errorf("cassandra.keyspace %q must be a valid CQL identifier", c.Keyspace)
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("cassandra.port %d must be between 0 and 65535", c.Port)
	}
	if c.ProtoVersion < 0 || c.ProtoVersion > 5 {
		return fmt.Errorf("cassandra.protoVersion %d must be between 0 and 5", c.ProtoVersion)
	}
	if c.NumConns < 0 || c.NumConns > maxNumConnsLimit {
		return fmt.Errorf("cassandra.numConns %d must be between 1 and %d", c.NumConns, maxNumConnsLimit)
	}
	if c.Timeout < 0 {
		return fmt.Errorf("cassandra.timeout cannot be negative: %v", c.Timeout)
	}
	if c.ConnectTimeout < 0 {
		return fmt.Errorf("cassandra.connectTimeout cannot be negative: %v", c.ConnectTimeout)
	}
	if c.KeepAlive < 0 {
		return fmt.Errorf("cassandra.keepAlive cannot be negative: %v", c.KeepAlive)
	}
	if err := validateCompressor(c.Compressor); err != nil {
		return err
	}
	if err := validateSerialConsistency(c.SerialConsistency); err != nil {
		return err
	}
	return validateSSL(c.SSL)
}

func validateCompressor(compressor string) error {
	switch strings.TrimSpace(strings.ToLower(compressor)) {
	case "", "snappy", "lz4":
		return nil
	default:
		return fmt.Errorf("cassandra.compressor %q must be \"\", \"snappy\", or \"lz4\"", compressor)
	}
}

func validateSerialConsistency(sc string) error {
	switch strings.TrimSpace(strings.ToUpper(sc)) {
	case "", "SERIAL", "LOCAL_SERIAL":
		return nil
	default:
		return fmt.Errorf("cassandra.serialConsistency %q must be \"\", \"SERIAL\", or \"LOCAL_SERIAL\"", sc)
	}
}

func validateSSL(ssl SSLConfig) error {
	if (ssl.CertPath == "") != (ssl.KeyPath == "") {
		return errors.New("cassandra.ssl requires both certPath and keyPath when using client certificates")
	}
	return nil
}

// ValidateRuntime checks batching, concurrency, retry, TTL, and mapping settings.
func (c *Cassandra) ValidateRuntime() error {
	if c == nil {
		return errors.New("cassandra config cannot be nil")
	}
	if c.TableName != "" && !IsValidCQLIdentifier(c.TableName) {
		return fmt.Errorf("cassandra.tableName %q must be a valid CQL identifier", c.TableName)
	}
	if err := c.validateBatchBounds(); err != nil {
		return err
	}
	if err := c.validateRetryBounds(); err != nil {
		return err
	}
	return c.validateCollectionMappings()
}

func (c *Cassandra) validateBatchBounds() error {
	if c.BatchSizeLimit < minBatchSizeLimit || c.BatchSizeLimit > maxBatchSizeLimit {
		return fmt.Errorf("cassandra.batchSizeLimit %d must be between %d and %d",
			c.BatchSizeLimit, minBatchSizeLimit, maxBatchSizeLimit)
	}
	if c.BatchByteSizeLimit < 1 || c.BatchByteSizeLimit > maxBatchByteSize {
		return fmt.Errorf("cassandra.batchByteSizeLimit %d must be between 1 and %d",
			c.BatchByteSizeLimit, maxBatchByteSize)
	}
	if c.BatchTickerDuration <= 0 {
		return fmt.Errorf("cassandra.batchTickerDuration must be positive: %v", c.BatchTickerDuration)
	}
	if c.MaxInFlightRequests < minMaxInFlightRequests || c.MaxInFlightRequests > maxMaxInFlightRequests {
		return fmt.Errorf("cassandra.maxInFlightRequests %d must be between %d and %d",
			c.MaxInFlightRequests, minMaxInFlightRequests, maxMaxInFlightRequests)
	}
	if c.ConcurrentRequest < minConcurrentRequest || c.ConcurrentRequest > maxConcurrentRequest {
		return fmt.Errorf("cassandra.concurrentRequest %d must be between %d and %d",
			c.ConcurrentRequest, minConcurrentRequest, maxConcurrentRequest)
	}
	if c.DefaultTTL < 0 {
		return fmt.Errorf("cassandra.defaultTTL cannot be negative: %v", c.DefaultTTL)
	}
	switch strings.TrimSpace(strings.ToLower(c.BatchType)) {
	case "", "unlogged", "logged":
	default:
		return fmt.Errorf("cassandra.batchType %q must be \"unlogged\" or \"logged\"", c.BatchType)
	}
	return nil
}

func (c *Cassandra) validateRetryBounds() error {
	if c.RetryPolicy.NumRetries < -1 || c.RetryPolicy.NumRetries > maxNumRetriesLimit {
		return fmt.Errorf("cassandra.retryPolicy.numRetries %d must be -1 or between 0 and %d",
			c.RetryPolicy.NumRetries, maxNumRetriesLimit)
	}
	if c.RetryPolicy.MinRetryDelay < 0 {
		return fmt.Errorf("cassandra.retryPolicy.minRetryDelay cannot be negative: %v", c.RetryPolicy.MinRetryDelay)
	}
	if c.RetryPolicy.MaxRetryDelay < 0 {
		return fmt.Errorf("cassandra.retryPolicy.maxRetryDelay cannot be negative: %v", c.RetryPolicy.MaxRetryDelay)
	}
	if c.RetryPolicy.MaxRetryDelay > 0 && c.RetryPolicy.MinRetryDelay > c.RetryPolicy.MaxRetryDelay {
		return fmt.Errorf("cassandra.retryPolicy.minRetryDelay (%v) cannot exceed maxRetryDelay (%v)",
			c.RetryPolicy.MinRetryDelay, c.RetryPolicy.MaxRetryDelay)
	}
	return nil
}

func (c *Cassandra) validateCollectionMappings() error {
	for i, m := range c.CollectionTableMapping {
		if !IsValidCQLIdentifier(m.TableName) {
			return fmt.Errorf("cassandra.collectionTableMapping[%d].tableName %q must be a valid CQL identifier",
				i, m.TableName)
		}
		if len(m.FieldMappings) == 0 {
			return fmt.Errorf("cassandra.collectionTableMapping[%d].fieldMappings cannot be empty for table %s",
				i, m.TableName)
		}
		if m.TTL < 0 {
			return fmt.Errorf("cassandra.collectionTableMapping[%d].ttl cannot be negative for table %s",
				i, m.TableName)
		}
		for col := range m.FieldMappings {
			if !IsValidCQLIdentifier(col) {
				return fmt.Errorf("cassandra.collectionTableMapping[%d].fieldMappings column %q must be a valid CQL identifier",
					i, col)
			}
		}
		for _, pk := range m.PrimaryKeyFields {
			if _, exists := m.FieldMappings[pk]; !exists {
				return fmt.Errorf("primaryKeyField %q not found in fieldMappings for table %s", pk, m.TableName)
			}
		}
	}
	return nil
}

// Clone returns a deep copy of Connector so caller-owned config is never mutated.
func (c *Connector) Clone() *Connector {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Dcp.Hosts = slices.Clone(c.Dcp.Hosts)
	cp.Dcp.CollectionNames = slices.Clone(c.Dcp.CollectionNames)
	if c.Dcp.Scopes != nil {
		cp.Dcp.Scopes = make([]dcpConfig.ScopeFilter, len(c.Dcp.Scopes))
		for i, sc := range c.Dcp.Scopes {
			cp.Dcp.Scopes[i] = dcpConfig.ScopeFilter{
				Name:        sc.Name,
				Collections: slices.Clone(sc.Collections),
			}
		}
	}
	cp.Dcp.Metadata.Config = maps.Clone(c.Dcp.Metadata.Config)
	cp.Cassandra = c.Cassandra.Clone()
	return &cp
}

// Clone returns a deep copy of Cassandra.
func (c Cassandra) Clone() Cassandra {
	cp := c
	cp.Hosts = slices.Clone(c.Hosts)
	if c.CollectionTableMapping != nil {
		cp.CollectionTableMapping = make([]CollectionTableMapping, len(c.CollectionTableMapping))
		for i, m := range c.CollectionTableMapping {
			cp.CollectionTableMapping[i] = CollectionTableMapping{
				FieldMappings:    maps.Clone(m.FieldMappings),
				PrimaryKeyFields: slices.Clone(m.PrimaryKeyFields),
				Collection:       m.Collection,
				TableName:        m.TableName,
				TTL:              m.TTL,
			}
		}
	}
	return cp
}

// Redacted returns a deep copy of Cassandra with sensitive credentials masked.
func (c Cassandra) Redacted() Cassandra {
	cp := c.Clone()
	if cp.Password != "" {
		cp.Password = redactedValue
	}
	cp.Hosts = sanitizeHostsForLog(cp.Hosts)
	return cp
}

// Redacted returns a deep copy of Connector with sensitive credentials masked.
func (c Connector) Redacted() Connector {
	cp := c.Clone()
	if cp.Dcp.Password != "" {
		cp.Dcp.Password = redactedValue
	}
	cp.Dcp.Hosts = sanitizeHostsForLog(cp.Dcp.Hosts)
	cp.Cassandra = cp.Cassandra.Redacted()
	return *cp
}

type cassandraAlias Cassandra

// MarshalJSON serializes Cassandra with sensitive credentials redacted.
func (c Cassandra) MarshalJSON() ([]byte, error) {
	return json.Marshal(cassandraAlias(c.Redacted()))
}

// String renders a redacted JSON summary of Cassandra.
func (c Cassandra) String() string {
	b, err := json.Marshal(c)
	if err != nil {
		return fmt.Sprintf("Cassandra{keyspace:%q}", c.Keyspace)
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credentials redacted.
func (c Cassandra) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

type connectorAlias Connector

// MarshalJSON serializes Connector with sensitive credentials redacted.
func (c Connector) MarshalJSON() ([]byte, error) {
	return json.Marshal(connectorAlias(c.Redacted()))
}

// String renders a redacted JSON summary of Connector.
func (c Connector) String() string {
	b, err := json.Marshal(c)
	if err != nil {
		return fmt.Sprintf("Connector{keyspace:%q}", c.Cassandra.Keyspace)
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credentials redacted.
func (c Connector) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
