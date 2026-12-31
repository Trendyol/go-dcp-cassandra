package dcpcassandra

import (
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"

	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/config"
	connectorpkg "github.com/Trendyol/go-dcp-cassandra/connector"
	"github.com/Trendyol/go-dcp-cassandra/couchbase"
	"github.com/Trendyol/go-dcp-cassandra/metric"
)

const (
	defaultConnectorShutdownDrainTimeout = 15 * time.Second
	defaultSimpleKeyColumn               = "key"
)

var envPlaceholderPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Mapper maps a single Couchbase DCP event into zero or more Cassandra models.
type Mapper func(event couchbase.Event) []cassandra.Model

// BatchMapper maps a full go-dcp batch of events in a single call, returning one model slice per item.
type BatchMapper func(batch *models.Batch) [][]cassandra.Model

// Connector controls the lifecycle of a Couchbase DCP-to-Cassandra connector.
type Connector interface {
	Start()
	Close()
	GetBulk() *cassandra.Bulk
	GetDcpClient() dcpCouchbase.Client
	GetSession() cassandra.Session
}

type shutdownHookCollector struct {
	prometheus.Collector
	onClose func()
}

func (s *shutdownHookCollector) Close() {
	if s != nil && s.onClose != nil {
		s.onClose()
	}
}

type connector struct {
	dcp                  dcp.Dcp
	bulk                 *cassandra.Bulk
	mapper               Mapper
	batchMapper          BatchMapper
	tableMapper          *connectorpkg.CollectionTableMapper
	config               *config.Connector
	stateMu              sync.Mutex
	shutdownDrainTimeout time.Duration
	drainTimerMu         sync.Mutex
	drainTimer           *time.Timer
	drainTimerOnce       sync.Once
	drainTimerStopped    bool
	closeOnce            sync.Once
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	drainTimedOut        atomic.Bool
	useTableMapper       bool
	started              bool
	closing              bool
}

func (c *connector) isFiniteMode() bool {
	return c != nil && c.config != nil && c.config.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	c.stateMu.Unlock()

	startReturned := false
	defer func() {
		c.markClosing()
		var fatal any
		if c.bulk != nil {
			c.bulk.MarkShuttingDown()
			c.bulk.Close()
			fatal = c.bulk.TakeFatalErr()
		}
		c.stopShutdownDrainTimer()
		if startReturned && fatal != nil {
			panic(fatal)
		}
		if startReturned && c.isFiniteMode() && !c.explicitClose.Load() && c.drainTimedOut.Load() {
			panic(errors.New("finite mode shutdown drain timed out before final Cassandra writes completed"))
		}
	}()
	c.dcp.Start()
	startReturned = true
}

func (c *connector) armShutdownDrainTimer() {
	c.drainTimerOnce.Do(func() {
		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		if c.isFiniteMode() && !c.explicitClose.Load() &&
			(c.shutdownDrainTimeout <= 0 || c.shutdownDrainTimeout == defaultConnectorShutdownDrainTimeout) &&
			c.config.Cassandra.Timeout > 0 {
			drainTimeout = max(drainTimeout, c.config.Cassandra.Timeout+5*time.Second)
		}
		timer := time.AfterFunc(drainTimeout, func() {
			c.drainTimedOut.Store(true)
			c.bulk.Cancel()
		})
		c.drainTimerMu.Lock()
		stopped := c.drainTimerStopped
		if !stopped {
			c.drainTimer = timer
		}
		c.drainTimerMu.Unlock()
		if stopped {
			timer.Stop()
		}
	})
}

func (c *connector) stopShutdownDrainTimer() {
	c.drainTimerMu.Lock()
	c.drainTimerStopped = true
	timer := c.drainTimer
	c.drainTimer = nil
	c.drainTimerMu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (c *connector) markClosing() {
	c.stateMu.Lock()
	c.closing = true
	c.stateMu.Unlock()
}

func (c *connector) beginShutdown() {
	c.shuttingDown.Store(true)
	c.markClosing()
	if c.bulk != nil {
		c.bulk.MarkShuttingDown()
	}
	c.armShutdownDrainTimer()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.explicitClose.Store(true)
		if c.bulk != nil {
			c.bulk.MarkExplicitClose()
		}
		c.beginShutdown()
		defer c.stopShutdownDrainTimer()

		if c.dcp != nil {
			c.dcp.Close()
		}
		if c.bulk != nil {
			c.bulk.Close()
		}
	})
}

func (c *connector) GetBulk() *cassandra.Bulk {
	if c == nil {
		return nil
	}
	return c.bulk
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) GetSession() cassandra.Session {
	if c == nil || c.bulk == nil {
		return nil
	}
	return c.bulk.GetSession()
}

func batchItemToEvent(item *models.BatchItem) (couchbase.Event, bool) {
	params := couchbase.EventParams{
		ScopeName:      item.ScopeName,
		CollectionName: item.CollectionName,
		EventTime:      item.EventTime,
		Key:            item.Key,
		Value:          item.Value,
		Cas:            item.Cas,
		SeqNo:          item.Offset.SeqNo,
		RevNo:          item.RevNo,
		VbUuid:         item.Offset.VbUUID,
		VbID:           item.VbID,
	}
	switch item.Kind {
	case models.BatchEventMutation:
		return couchbase.NewMutateEventWithParams(params), true
	case models.BatchEventExpiration:
		return couchbase.NewExpireEventWithParams(params), true
	case models.BatchEventDeletion:
		return couchbase.NewDeleteEventWithParams(params), true
	default:
		return couchbase.Event{}, false
	}
}

func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, string, []cassandra.Model) {
	ev, ok := batchItemToEvent(item)
	if !ok {
		return item.EventTime, string(item.Key), nil
	}
	if c.useTableMapper && c.tableMapper != nil {
		return item.EventTime, string(item.Key), c.tableMapper.MapEvent(ev)
	}
	return item.EventTime, string(item.Key), c.mapper(ev)
}

func (c *connector) mapParallel(batch *models.Batch) [][]cassandra.Model {
	return models.MapBatch(batch, 0, func(_ int, item *models.BatchItem) []cassandra.Model {
		_, _, actions := c.mapBatchItem(item)
		return actions
	})
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 || c.bulk.IsClosed() {
		return nil
	}
	origItems := batch.Items
	var skipped uint64

	if c.batchMapper != nil {
		view := batch.View()
		mapStart := time.Now()
		var mapDur time.Duration
		mapRecorded := false
		defer func() {
			if !mapRecorded {
				mapDur = time.Since(mapStart)
			}
			c.bulk.RecordMapperDuration(mapDur)
			c.bulk.RecordSkippedEvents(skipped)
		}()
		mapped := c.batchMapper(view)
		mapDur = time.Since(mapStart)
		mapRecorded = true
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.bulk.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, string, []cassandra.Model) {
				item := &origItems[i]
				if i >= len(mapped) || len(mapped[i]) == 0 {
					skipped++
					return item.EventTime, string(item.Key), nil
				}
				return item.EventTime, string(item.Key), mapped[i]
			},
			batch.Ack,
			batch.Commit,
		)
		return nil
	}

	if batch.Workers() > 1 && len(origItems) > 1 {
		start := time.Now()
		mapped := c.mapParallel(batch)
		c.bulk.RecordMapperDuration(time.Since(start))
		c.bulk.ProcessBatch(len(origItems), func(i int) (time.Time, string, []cassandra.Model) {
			item := &origItems[i]
			if len(mapped[i]) == 0 {
				skipped++
			}
			return item.EventTime, string(item.Key), mapped[i]
		}, batch.Ack, batch.Commit)
		c.bulk.RecordSkippedEvents(skipped)
		return nil
	}

	var mapDur time.Duration
	var mappedCount uint64
	defer func() {
		if mappedCount > 0 {
			c.bulk.RecordSkippedEvents(skipped)
			c.bulk.RecordMapperDuration(mapDur)
		}
	}()
	c.bulk.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, string, []cassandra.Model) {
			item := &origItems[i]
			mappedCount++
			start := time.Now()
			evTime, docKey, actions := c.mapBatchItem(item)
			mapDur += time.Since(start)
			if len(actions) == 0 {
				skipped++
			}
			return evTime, docKey, actions
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "", "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandYAMLEnvNodes(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode && (node.Tag == "!!str" || node.Tag == "") && strings.Contains(node.Value, "${") {
		replaced := false
		out := envPlaceholderPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			name := match[2 : len(match)-1]
			val, ok := os.LookupEnv(name)
			if !ok {
				return match
			}
			replaced = true
			return val
		})
		if replaced {
			node.Value = out
			if node.Style == 0 && !isYAMLNullLiteral(out) {
				node.Tag = ""
			} else if node.Style != 0 {
				node.Tag = "!!str"
			}
		}
	}
	for _, child := range node.Content {
		expandYAMLEnvNodes(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Connector, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(file, &doc); err != nil {
		return nil, err
	}
	expandYAMLEnvNodes(&doc)
	var c config.Connector
	if doc.Kind != 0 {
		if err := doc.Decode(&c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Connector, error) {
	switch v := cf.(type) {
	case *config.Connector:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Connector:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler cassandra.SinkResponseHandler
	session             cassandra.Session
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	mapperSet           bool
	loggerSet           bool
	newDcpClientFn      func(*dcpConfig.Dcp, *config.Connector, *connector, connectorOptions) (dcp.Dcp, error)
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Connector,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.Cassandra.BatchSizeLimit,
		MaxBytes:      cfg.Cassandra.BatchByteSizeLimit,
		FlushInterval: cfg.Cassandra.BatchTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func isBuiltinDcpMetadataType(metadataType string) bool {
	switch metadataType {
	case "", dcpConfig.MetadataTypeCouchbase, dcpConfig.MetadataTypeFile, dcpConfig.MetadataTypeNoop:
		return true
	default:
		return false
	}
}

func prepareConnectorConfig(cf any, opts connectorOptions) (*config.Connector, error) {
	cfg, err := newConfig(cf)
	if err != nil {
		return nil, err
	}
	if opts.mapperSet && opts.mapper == nil && opts.batchMapper == nil {
		return nil, errors.New("mapper cannot be nil")
	}
	cpType, err := config.NormalizeCheckpointType(cfg.Dcp.Checkpoint.Type)
	if err != nil {
		return nil, err
	}
	cfg.ApplyDefaults()
	cfg.Dcp.Checkpoint.Type = cpType

	if opts.session == nil {
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
	} else if err := cfg.Cassandra.ValidateRuntime(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func attachConnectorMetadata(dcpClient dcp.Dcp, opts connectorOptions) error {
	switch {
	case opts.md != nil:
		dcpClient.SetMetadata(opts.md)
	case opts.mdFunc != nil:
		custom := opts.mdFunc(dcpClient.GetClient())
		if custom == nil {
			return errors.New("metadata func returned nil")
		}
		dcpClient.SetMetadata(custom)
	}
	return nil
}

func buildSimpleMapper(tableName string) Mapper {
	if tableName == "" {
		return SimpleDefaultMapper
	}
	return func(event couchbase.Event) []cassandra.Model {
		if event.IsDeleted || event.IsExpired {
			return []cassandra.Model{&cassandra.Raw{
				Table:     tableName,
				Filter:    map[string]any{defaultSimpleKeyColumn: string(event.Key)},
				Operation: cassandra.Delete,
				ID:        string(event.Key),
			}}
		}
		if event.IsMutated {
			return []cassandra.Model{&cassandra.Raw{
				Table: tableName,
				Document: map[string]any{
					defaultSimpleKeyColumn: string(event.Key),
					"data":                 string(event.Value),
				},
				Operation: cassandra.Upsert,
				ID:        string(event.Key),
			}}
		}
		return nil
	}
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	cfg, err := prepareConnectorConfig(cf, opts)
	if err != nil {
		return nil, err
	}

	metadataType := strings.TrimSpace(cfg.Dcp.Metadata.Type)
	if opts.md == nil && opts.mdFunc == nil && !isBuiltinDcpMetadataType(metadataType) {
		return nil, errors.New("unsupported metadata type: " + metadataType)
	}

	if opts.loggerSet {
		logger.Set(opts.customLogger)
	}
	printConfiguration(cfg.Cassandra)

	conn := &connector{
		config:               cfg,
		batchMapper:          opts.batchMapper,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	switch {
	case opts.batchMapper != nil:
	case opts.mapperSet && opts.mapper != nil:
		conn.mapper = opts.mapper
	case len(cfg.Cassandra.CollectionTableMapping) > 0:
		conn.tableMapper = connectorpkg.NewCollectionTableMapper(cfg.Cassandra.CollectionTableMapping, cfg.Cassandra.DefaultTTL)
		conn.useTableMapper = true
	default:
		conn.mapper = buildSimpleMapper(cfg.Cassandra.TableName)
	}

	dcpCfg := cfg.Dcp
	if opts.md != nil || opts.mdFunc != nil {
		dcpCfg.Metadata.Type = dcpConfig.MetadataTypeNoop
	}

	dcpFactory := opts.newDcpClientFn
	if dcpFactory == nil {
		dcpFactory = newDcpClient
	}
	dcpClient, err := dcpFactory(&dcpCfg, cfg, conn, opts)
	if err != nil {
		logger.Log.Error("Dcp error", "error", config.SanitizeCredentialsInText(err.Error()))
		return nil, err
	}
	conn.dcp = dcpClient

	cleanupDcp := func() {
		if dcpClient != nil {
			dcpClient.Close()
		}
	}

	if err := attachConnectorMetadata(dcpClient, opts); err != nil {
		cleanupDcp()
		return nil, err
	}

	bulkProcessor, err := cassandra.NewBulkWithOptions(cfg, func() { dcpClient.Commit() }, cassandra.Options{
		Session:             opts.session,
		SinkResponseHandler: opts.sinkResponseHandler,
	})
	if err != nil {
		cleanupDcp()
		return nil, err
	}
	conn.bulk = bulkProcessor

	dcpClient.SetEventHandler(&DcpEventHandler{
		isFinite: cfg.Dcp.IsDcpModeFinite(),
		bulk:     bulkProcessor,
	})

	collector := metric.NewMetricCollector(bulkProcessor)
	hookedCollector := &shutdownHookCollector{
		Collector: collector,
		onClose: func() {
			conn.beginShutdown()
		},
	}
	collectors := make([]prometheus.Collector, 0, 1+len(opts.metricCollectors))
	collectors = append(collectors, hookedCollector)
	collectors = append(collectors, opts.metricCollectors...)
	dcpClient.SetMetricCollectors(collectors...)

	return conn, nil
}

func printConfiguration(cfg config.Cassandra) {
	b, err := json.Marshal(cfg)
	if err != nil {
		logger.Log.Error("error while marshaling cassandra configuration", "error", err)
		return
	}
	logger.Log.Info("using cassandra config", "config", string(b))
}

// SimpleDefaultMapper maps mutations to upserts and deletes/expirations to deletes on example_table.
func SimpleDefaultMapper(event couchbase.Event) []cassandra.Model {
	if event.IsDeleted || event.IsExpired {
		return []cassandra.Model{&cassandra.Raw{
			Table:     "example_table",
			Filter:    map[string]any{defaultSimpleKeyColumn: string(event.Key)},
			Operation: cassandra.Delete,
			ID:        string(event.Key),
		}}
	}
	raw := cassandra.Raw{
		Table: "example_table",
		Document: map[string]any{
			defaultSimpleKeyColumn: string(event.Key),
			"data":                 string(event.Value),
		},
		Operation: cassandra.Upsert,
		ID:        string(event.Key),
	}
	return []cassandra.Model{&raw}
}

// ConnectorBuilder configures and builds a Couchbase DCP-to-Cassandra Connector.
type ConnectorBuilder struct {
	config              any
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler cassandra.SinkResponseHandler
	session             cassandra.Session
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	mapperSet           bool
	loggerSet           bool
}

func NewConnectorBuilder(cf any) ConnectorBuilder {
	return ConnectorBuilder{
		config: cf,
		mapper: SimpleDefaultMapper,
	}
}

func (c ConnectorBuilder) SetMapper(mapper Mapper) ConnectorBuilder {
	c.mapper = mapper
	c.batchMapper = nil
	c.mapperSet = true
	return c
}

func (c ConnectorBuilder) SetBatchMapper(batchMapper BatchMapper) ConnectorBuilder {
	c.batchMapper = batchMapper
	c.mapper = nil
	c.mapperSet = true
	return c
}

func (c ConnectorBuilder) SetSinkResponseHandler(handler cassandra.SinkResponseHandler) ConnectorBuilder {
	c.sinkResponseHandler = handler
	return c
}

func (c ConnectorBuilder) SetSession(session cassandra.Session) ConnectorBuilder {
	c.session = session
	return c
}

func (c ConnectorBuilder) SetMetadata(metadata md.Metadata) ConnectorBuilder {
	c.md = metadata
	c.mdFunc = nil
	return c
}

func (c ConnectorBuilder) SetMetadataFunc(fn func(client dcpCouchbase.Client) md.Metadata) ConnectorBuilder {
	c.mdFunc = fn
	c.md = nil
	return c
}

func (c ConnectorBuilder) SetLogger(l *slog.Logger) ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

func (c ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) ConnectorBuilder {
	c.metricCollectors = append(slices.Clone(c.metricCollectors), collectors...)
	return c
}

func (c ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		sinkResponseHandler: c.sinkResponseHandler,
		session:             c.session,
		md:                  c.md,
		mdFunc:              c.mdFunc,
		customLogger:        c.customLogger,
		metricCollectors:    slices.Clone(c.metricCollectors),
		mapperSet:           c.mapperSet,
		loggerSet:           c.loggerSet,
	})
}
