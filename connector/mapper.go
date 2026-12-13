package connector

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp-cassandra/cassandra"
	"github.com/Trendyol/go-dcp-cassandra/config"
	"github.com/Trendyol/go-dcp-cassandra/couchbase"
)

var (
	globalMapperMu sync.RWMutex
	globalMapper   *CollectionTableMapper
)

// CollectionTableMapper resolves Couchbase collections to Cassandra tables without global mutable state.
type CollectionTableMapper struct {
	exact      map[string]config.CollectionTableMapping
	fallback   *config.CollectionTableMapping
	defaultTTL time.Duration
}

// NewCollectionTableMapper constructs an immutable per-connector mapping index.
func NewCollectionTableMapper(mappings []config.CollectionTableMapping, defaultTTL time.Duration) *CollectionTableMapper {
	idx := &CollectionTableMapper{
		exact:      make(map[string]config.CollectionTableMapping, len(mappings)),
		defaultTTL: defaultTTL,
	}
	for _, m := range mappings {
		cp := config.CollectionTableMapping{
			FieldMappings:    maps.Clone(m.FieldMappings),
			PrimaryKeyFields: slices.Clone(m.PrimaryKeyFields),
			Collection:       m.Collection,
			TableName:        m.TableName,
			TTL:              m.TTL,
		}
		if _, exists := idx.exact[cp.Collection]; !exists {
			idx.exact[cp.Collection] = cp
		}
		if idx.fallback == nil && (cp.Collection == "" || cp.Collection == "_default") {
			fb := cp
			idx.fallback = &fb
		}
	}
	return idx
}

// MapEvent maps a single DCP event using this connector's collection table mappings.
func (m *CollectionTableMapper) MapEvent(event couchbase.Event) []cassandra.Model {
	if m == nil {
		panic("collectionTableMappings is not initialized")
	}
	if !event.IsMutated && !event.IsDeleted && !event.IsExpired {
		return nil
	}
	mapping := m.findMapping(event.ScopeName, event.CollectionName)
	if event.IsMutated {
		model := buildUpsertModel(mapping, event, m.defaultTTL)
		return []cassandra.Model{&model}
	}
	model := buildDeleteModel(mapping, event)
	return []cassandra.Model{&model}
}

func (m *CollectionTableMapper) findMapping(scopeName, collectionName string) config.CollectionTableMapping {
	if scopeName != "" && collectionName != "" {
		if mapping, ok := m.exact[scopeName+"."+collectionName]; ok {
			return mapping
		}
	}
	if mapping, ok := m.exact[collectionName]; ok {
		return mapping
	}
	if m.fallback != nil {
		return *m.fallback
	}
	panic("no mapping found for collection: " + collectionName)
}

// SetCollectionTableMappings updates the package-level DefaultMapper configuration.
// New connectors use an isolated per-connector CollectionTableMapper internally.
func SetCollectionTableMappings(mappings *[]config.CollectionTableMapping) {
	globalMapperMu.Lock()
	defer globalMapperMu.Unlock()
	if mappings == nil {
		globalMapper = nil
		return
	}
	globalMapper = NewCollectionTableMapper(*mappings, 0)
}

// DefaultMapper maps a DCP event using the global mappings set via SetCollectionTableMappings.
func DefaultMapper(event couchbase.Event) []cassandra.Model {
	globalMapperMu.RLock()
	m := globalMapper
	globalMapperMu.RUnlock()
	if m == nil {
		panic("collectionTableMappings is not initialized. Call SetCollectionTableMappings first.")
	}
	return m.MapEvent(event)
}

func getNestedField(document map[string]any, fieldPath string) (any, bool) {
	if !strings.Contains(fieldPath, ".") {
		value, exists := document[fieldPath]
		return value, exists
	}
	parts := strings.Split(fieldPath, ".")
	current := document
	for i, part := range parts {
		value, exists := current[part]
		if !exists {
			return nil, false
		}
		if i == len(parts)-1 {
			return value, true
		}
		nested, ok := value.(map[string]any)
		if !ok {
			return nil, false
		}
		current = nested
	}
	return nil, false
}

func convertFieldValue(fieldPath string, value any) any {
	if fieldPath == "date" {
		switch v := value.(type) {
		case float64:
			return v
		case string:
			if parsed, err := strconv.ParseFloat(v, 64); err == nil {
				return parsed
			}
			return 0.0
		case int:
			return float64(v)
		case int64:
			return float64(v)
		}
	}
	return value
}

func buildUpsertModel(mapping config.CollectionTableMapping, event couchbase.Event, defaultTTL time.Duration) cassandra.Raw {
	var sourceDocument map[string]any
	if len(event.Value) > 0 {
		if err := json.Unmarshal(event.Value, &sourceDocument); err != nil {
			sourceDocument = make(map[string]any)
		}
	}
	if sourceDocument == nil {
		sourceDocument = make(map[string]any)
	}

	targetDocument := make(map[string]any, len(mapping.FieldMappings))
	for cassandraColumn, sourceField := range mapping.FieldMappings {
		switch sourceField {
		case "_key":
			targetDocument[cassandraColumn] = string(event.Key)
		case "documentData":
			targetDocument[cassandraColumn] = string(event.Value)
		default:
			if fieldValue, exists := getNestedField(sourceDocument, sourceField); exists {
				targetDocument[cassandraColumn] = convertFieldValue(sourceField, fieldValue)
			} else {
				targetDocument[cassandraColumn] = nil
			}
		}
	}

	ttl := mapping.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}

	return cassandra.Raw{
		Table:     mapping.TableName,
		Document:  targetDocument,
		Operation: cassandra.Upsert,
		ID:        string(event.Key),
		TTL:       ttl,
	}
}

func buildDeleteModel(mapping config.CollectionTableMapping, event couchbase.Event) cassandra.Raw {
	var sourceDocument map[string]any
	if len(event.Value) > 0 {
		if err := json.Unmarshal(event.Value, &sourceDocument); err != nil {
			sourceDocument = make(map[string]any)
		}
	}
	if sourceDocument == nil {
		sourceDocument = make(map[string]any)
	}

	filter := make(map[string]any, len(mapping.FieldMappings))
	for cassandraColumn, sourceField := range mapping.FieldMappings {
		switch sourceField {
		case "_key":
			filter[cassandraColumn] = string(event.Key)
		case "documentData":
		default:
			if fieldValue, exists := getNestedField(sourceDocument, sourceField); exists {
				filter[cassandraColumn] = convertFieldValue(sourceField, fieldValue)
			}
		}
	}

	if len(mapping.PrimaryKeyFields) > 0 {
		pkSet := make(map[string]struct{}, len(mapping.PrimaryKeyFields))
		for _, pk := range mapping.PrimaryKeyFields {
			pkSet[pk] = struct{}{}
		}
		for col := range filter {
			if _, ok := pkSet[col]; !ok {
				delete(filter, col)
			}
		}
	}

	return cassandra.Raw{
		Table:     mapping.TableName,
		Filter:    filter,
		Operation: cassandra.Delete,
		ID:        string(event.Key),
	}
}
