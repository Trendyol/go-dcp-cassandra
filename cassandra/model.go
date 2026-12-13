package cassandra

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

type OperationType string

const (
	Insert   OperationType = "insert"
	Update   OperationType = "update"
	Delete   OperationType = "delete"
	Upsert   OperationType = "upsert"
	RawQuery OperationType = "raw"
)

// Model represents a Cassandra write operation produced by a mapper.
type Model interface {
	Convert() *ExecArgs
}

// Raw describes a Cassandra table mutation (INSERT/UPSERT/UPDATE/DELETE) or raw CQL query.
type Raw struct {
	Keyspace   string
	Table      string
	Document   map[string]any
	Operation  OperationType
	Filter     map[string]any
	RowKey     map[string]any
	Query      string
	Values     []any
	ID         string
	Timestamp  int64
	TTL        time.Duration
	Idempotent bool
}

// ExecArgs holds the normalized arguments for executing a Cassandra model.
type ExecArgs struct {
	Keyspace   string
	Document   map[string]any
	Filter     map[string]any
	Query      string
	Values     []any
	Table      string
	Operation  OperationType
	Timestamp  int64
	TTL        time.Duration
	Idempotent bool
}

func (r *Raw) Convert() *ExecArgs {
	if r == nil {
		return nil
	}
	return &ExecArgs{
		Keyspace:   r.Keyspace,
		Table:      r.Table,
		Document:   r.Document,
		Operation:  r.Operation,
		Filter:     r.Filter,
		Query:      r.Query,
		Values:     r.Values,
		Timestamp:  r.Timestamp,
		TTL:        r.TTL,
		Idempotent: r.Idempotent,
	}
}

func (r *Raw) isRawCQL() bool {
	return r != nil && (r.Operation == RawQuery || (r.Query != "" && r.Operation == ""))
}

func (r *Raw) isIdempotent() bool {
	if r == nil {
		return true
	}
	if r.isRawCQL() {
		return r.Idempotent
	}
	return true
}

func (r *Raw) orderingKey(defaultKeyspace, fallbackKey string) string {
	if r == nil {
		return ""
	}
	ks := r.Keyspace
	if ks == "" {
		ks = defaultKeyspace
	}
	if r.Operation == RawQuery || (r.Query != "" && r.Table == "") {
		if r.ID != "" {
			return ks + "\x00" + r.Table + "\x00" + r.ID
		}
		if fallbackKey != "" && r.Table != "" {
			return ks + "\x00" + r.Table + "\x00" + fallbackKey
		}
		return ""
	}
	if r.ID != "" {
		return ks + "\x00" + r.Table + "\x00" + r.ID
	}
	if len(r.RowKey) > 0 {
		return ks + "\x00" + r.Table + "\x00" + canonicalMapKey(r.RowKey)
	}
	if fallbackKey != "" {
		return ks + "\x00" + r.Table + "\x00" + fallbackKey
	}
	if (r.Operation == Delete || r.Operation == Update) && len(r.Filter) > 0 {
		return ks + "\x00" + r.Table + "\x00" + canonicalMapKey(r.Filter)
	}
	return ""
}

func canonicalMapKey(m map[string]any) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\x1f')
		}
		b.WriteString(k)
		b.WriteByte('=')
		_, _ = fmt.Fprint(&b, m[k])
	}
	return b.String()
}
