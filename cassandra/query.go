package cassandra

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

const defaultMaxCachedStmts = 4096

func (b *Bulk) targetKeyspace(raw *Raw) (string, error) {
	ks := b.keyspace
	if raw != nil && raw.Keyspace != "" {
		ks = raw.Keyspace
	}
	if !config.IsValidCQLIdentifier(ks) {
		return "", fmt.Errorf("invalid Cassandra keyspace identifier %q", ks)
	}
	return ks, nil
}

func validateTableAndColumns(table string, cols ...[]string) error {
	if !config.IsValidCQLIdentifier(table) {
		return fmt.Errorf("invalid Cassandra table identifier %q", table)
	}
	for _, list := range cols {
		for _, col := range list {
			if !config.IsValidCQLIdentifier(col) {
				return fmt.Errorf("invalid Cassandra column identifier %q", col)
			}
		}
	}
	return nil
}

func resolveTTLSeconds(rawTTL, defaultTTL time.Duration) int64 {
	ttl := rawTTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	if ttl <= 0 {
		return 0
	}
	secs := int64(ttl / time.Second)
	if secs == 0 {
		return 1
	}
	return secs
}

func formatUsingClause(hasTS, hasTTL bool) string {
	switch {
	case hasTS && hasTTL:
		return "USING TIMESTAMP ? AND TTL ?"
	case hasTS:
		return "USING TIMESTAMP ?"
	case hasTTL:
		return "USING TTL ?"
	default:
		return ""
	}
}

func (b *Bulk) getCachedPreparedStatement(cacheKey string, raw *Raw, operation string) string {
	return b.getCachedPreparedStatementOpts(cacheKey, b.effectiveKeyspace(raw), raw, operation, raw.Timestamp > 0, false)
}

func (b *Bulk) effectiveKeyspace(raw *Raw) string {
	if raw != nil && raw.Keyspace != "" {
		return raw.Keyspace
	}
	return b.keyspace
}

func (b *Bulk) getCachedPreparedStatementOpts(
	cacheKey, keyspace string,
	raw *Raw,
	operation string,
	hasTS, hasTTL bool,
) string {
	b.preparedStmtsMutex.RLock()
	if query, exists := b.preparedStmts[cacheKey]; exists {
		b.preparedStmtsMutex.RUnlock()
		return query
	}
	b.preparedStmtsMutex.RUnlock()

	b.preparedStmtsMutex.Lock()
	defer b.preparedStmtsMutex.Unlock()

	if b.preparedStmts == nil {
		b.preparedStmts = make(map[string]string)
	}
	if query, exists := b.preparedStmts[cacheKey]; exists {
		return query
	}

	query := buildCQLTemplate(keyspace, raw, operation, hasTS, hasTTL)

	maxCap := b.maxCachedStmts
	if maxCap <= 0 {
		maxCap = defaultMaxCachedStmts
	}
	if len(b.preparedStmts) >= maxCap {
		clear(b.preparedStmts)
	}
	b.preparedStmts[cacheKey] = query
	return query
}

func buildCQLTemplate(keyspace string, raw *Raw, operation string, hasTS, hasTTL bool) string {
	usingClause := formatUsingClause(hasTS, hasTTL)
	switch operation {
	case "INSERT":
		columns := sortedKeys(raw.Document)
		placeholders := make([]string, len(columns))
		for i := range placeholders {
			placeholders[i] = "?"
		}
		query := fmt.Sprintf("INSERT INTO %s.%s (%s) VALUES (%s)",
			keyspace, raw.Table, join(columns, ","), join(placeholders, ","))
		if usingClause != "" {
			query += " " + usingClause
		}
		return query
	case "UPDATE":
		docColumns := sortedKeys(raw.Document)
		setParts := make([]string, len(docColumns))
		for i, k := range docColumns {
			setParts[i] = k + " = ?"
		}
		filterColumns := sortedKeys(raw.Filter)
		whereParts := make([]string, len(filterColumns))
		for i, k := range filterColumns {
			whereParts[i] = k + " = ?"
		}
		if usingClause != "" {
			return fmt.Sprintf("UPDATE %s.%s %s SET %s WHERE %s",
				keyspace, raw.Table, usingClause, join(setParts, ","), join(whereParts, " AND "))
		}
		return fmt.Sprintf("UPDATE %s.%s SET %s WHERE %s",
			keyspace, raw.Table, join(setParts, ","), join(whereParts, " AND "))
	case "DELETE":
		filterColumns := sortedKeys(raw.Filter)
		whereParts := make([]string, len(filterColumns))
		for i, k := range filterColumns {
			whereParts[i] = k + " = ?"
		}
		if hasTS {
			return fmt.Sprintf("DELETE FROM %s.%s USING TIMESTAMP ? WHERE %s",
				keyspace, raw.Table, join(whereParts, " AND "))
		}
		return fmt.Sprintf("DELETE FROM %s.%s WHERE %s",
			keyspace, raw.Table, join(whereParts, " AND "))
	default:
		return ""
	}
}

func (b *Bulk) buildQueryAndValuesValidated(raw *Raw, includeTS bool) (string, []any, error) {
	if raw == nil {
		return "", nil, errors.New("cassandra raw model is nil")
	}
	if raw.Operation == RawQuery || (raw.Query != "" && raw.Operation == "") {
		if strings.TrimSpace(raw.Query) == "" {
			return "", nil, errors.New("cassandra raw CQL query cannot be empty")
		}
		return raw.Query, raw.Values, nil
	}
	ks, err := b.targetKeyspace(raw)
	if err != nil {
		return "", nil, err
	}
	hasTS := includeTS && raw.Timestamp > 0
	ttlSecs := resolveTTLSeconds(raw.TTL, b.defaultTTL)
	hasTTL := ttlSecs > 0

	switch raw.Operation {
	case Insert, Upsert, "":
		return b.buildInsertValuesValidated(ks, raw, hasTS, hasTTL, ttlSecs)
	case Update:
		return b.buildUpdateValuesValidated(ks, raw, hasTS, hasTTL, ttlSecs)
	case Delete:
		return b.buildDeleteValuesValidated(ks, raw, hasTS)
	default:
		return "", nil, fmt.Errorf("unsupported cassandra operation %q", raw.Operation)
	}
}

func (b *Bulk) buildInsertValuesValidated(ks string, raw *Raw, hasTS, hasTTL bool, ttlSecs int64) (string, []any, error) {
	if len(raw.Document) == 0 {
		return "", nil, fmt.Errorf("cassandra %s on table %q requires non-empty document", raw.Operation, raw.Table)
	}
	columns := sortedKeys(raw.Document)
	if err := validateTableAndColumns(raw.Table, columns); err != nil {
		return "", nil, err
	}
	cacheKey := fmt.Sprintf("INSERT:%s:%s:%s:%t:%t", ks, raw.Table, strings.Join(columns, ","), hasTS, hasTTL)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "INSERT", hasTS, hasTTL)
	values := make([]any, 0, len(columns)+2)
	for _, col := range columns {
		values = append(values, raw.Document[col])
	}
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	if hasTTL {
		values = append(values, ttlSecs)
	}
	return query, values, nil
}

func (b *Bulk) buildUpdateValuesValidated(ks string, raw *Raw, hasTS, hasTTL bool, ttlSecs int64) (string, []any, error) {
	if len(raw.Document) == 0 {
		return "", nil, fmt.Errorf("cassandra update on table %q requires non-empty document", raw.Table)
	}
	if len(raw.Filter) == 0 {
		return "", nil, fmt.Errorf("cassandra update on table %q requires non-empty filter", raw.Table)
	}
	docColumns := sortedKeys(raw.Document)
	filterColumns := sortedKeys(raw.Filter)
	if err := validateTableAndColumns(raw.Table, docColumns, filterColumns); err != nil {
		return "", nil, err
	}
	cacheKey := fmt.Sprintf("UPDATE:%s:%s:%s:%s:%t:%t",
		ks, raw.Table, strings.Join(docColumns, ","), strings.Join(filterColumns, ","), hasTS, hasTTL)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "UPDATE", hasTS, hasTTL)
	values := make([]any, 0, len(docColumns)+len(filterColumns)+2)
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	if hasTTL {
		values = append(values, ttlSecs)
	}
	for _, col := range docColumns {
		values = append(values, raw.Document[col])
	}
	for _, col := range filterColumns {
		values = append(values, raw.Filter[col])
	}
	return query, values, nil
}

func (b *Bulk) buildDeleteValuesValidated(ks string, raw *Raw, hasTS bool) (string, []any, error) {
	if len(raw.Filter) == 0 {
		return "", nil, fmt.Errorf("cassandra delete on table %q requires non-empty filter", raw.Table)
	}
	filterColumns := sortedKeys(raw.Filter)
	if err := validateTableAndColumns(raw.Table, filterColumns); err != nil {
		return "", nil, err
	}
	cacheKey := fmt.Sprintf("DELETE:%s:%s:%s:%t", ks, raw.Table, strings.Join(filterColumns, ","), hasTS)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "DELETE", hasTS, false)
	values := make([]any, 0, len(filterColumns)+1)
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	for _, col := range filterColumns {
		values = append(values, raw.Filter[col])
	}
	return query, values, nil
}

func (b *Bulk) buildInsertValues(raw *Raw, hasTS bool) (string, []any) {
	ks := b.effectiveKeyspace(raw)
	ttlSecs := resolveTTLSeconds(raw.TTL, b.defaultTTL)
	hasTTL := ttlSecs > 0
	columns := sortedKeys(raw.Document)
	cacheKey := fmt.Sprintf("INSERT:%s:%s:%s:%t:%t", ks, raw.Table, strings.Join(columns, ","), hasTS, hasTTL)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "INSERT", hasTS, hasTTL)
	values := make([]any, 0, len(columns)+2)
	for _, col := range columns {
		values = append(values, raw.Document[col])
	}
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	if hasTTL {
		values = append(values, ttlSecs)
	}
	return query, values
}

func (b *Bulk) buildUpdateValues(raw *Raw, hasTS bool) (string, []any) {
	ks := b.effectiveKeyspace(raw)
	ttlSecs := resolveTTLSeconds(raw.TTL, b.defaultTTL)
	hasTTL := ttlSecs > 0
	docColumns := sortedKeys(raw.Document)
	filterColumns := sortedKeys(raw.Filter)
	cacheKey := fmt.Sprintf("UPDATE:%s:%s:%s:%s:%t:%t",
		ks, raw.Table, strings.Join(docColumns, ","), strings.Join(filterColumns, ","), hasTS, hasTTL)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "UPDATE", hasTS, hasTTL)
	values := make([]any, 0, len(docColumns)+len(filterColumns)+2)
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	if hasTTL {
		values = append(values, ttlSecs)
	}
	for _, col := range docColumns {
		values = append(values, raw.Document[col])
	}
	for _, col := range filterColumns {
		values = append(values, raw.Filter[col])
	}
	return query, values
}

func (b *Bulk) buildDeleteValues(raw *Raw, hasTS bool) (string, []any) {
	ks := b.effectiveKeyspace(raw)
	filterColumns := sortedKeys(raw.Filter)
	cacheKey := fmt.Sprintf("DELETE:%s:%s:%s:%t", ks, raw.Table, strings.Join(filterColumns, ","), hasTS)
	query := b.getCachedPreparedStatementOpts(cacheKey, ks, raw, "DELETE", hasTS, false)
	values := make([]any, 0, len(filterColumns)+1)
	if hasTS {
		values = append(values, raw.Timestamp)
	}
	for _, col := range filterColumns {
		values = append(values, raw.Filter[col])
	}
	return query, values
}

func join(arr []string, sep string) string {
	return strings.Join(arr, sep)
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
