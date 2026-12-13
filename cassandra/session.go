package cassandra

import (
	"context"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

type BatchType int

const (
	LoggedBatch BatchType = iota
	UnloggedBatch
	CounterBatch
)

type Session interface {
	Query(string, ...any) Query
	PreparedQuery(string, ...any) Query
	NewBatch(BatchType) Batch
	Close()
}

type Query interface {
	Exec() error
}

// ContextQuery is an optional extension of Query supporting context cancellation and deadlines.
type ContextQuery interface {
	Query
	ExecContext(ctx context.Context) error
}

type Batch interface {
	Query(string, ...any)
	WithTimestamp(int64)
	Size() int
	ExecuteBatch() error
}

// ContextBatch is an optional extension of Batch supporting context cancellation and deadlines.
type ContextBatch interface {
	Batch
	ExecuteBatchContext(ctx context.Context) error
}

type GocqlSessionAdapter struct {
	*gocql.Session
}

func NewGocqlSessionAdapter(session *gocql.Session) *GocqlSessionAdapter {
	return &GocqlSessionAdapter{Session: session}
}

func (s *GocqlSessionAdapter) Query(stmt string, values ...any) Query {
	return &GocqlQueryAdapter{q: s.Session.Query(stmt, values...)}
}

// PreparedQuery delegates to gocql's internal prepared statement cache,
// which is already thread-safe.
func (s *GocqlSessionAdapter) PreparedQuery(stmt string, values ...any) Query {
	return &GocqlQueryAdapter{q: s.Session.Query(stmt, values...)}
}

func (s *GocqlSessionAdapter) NewBatch(batchType BatchType) Batch {
	var gocqlBatchType gocql.BatchType
	switch batchType {
	case LoggedBatch:
		gocqlBatchType = gocql.LoggedBatch
	case UnloggedBatch:
		gocqlBatchType = gocql.UnloggedBatch
	case CounterBatch:
		gocqlBatchType = gocql.CounterBatch
	default:
		gocqlBatchType = gocql.LoggedBatch
	}

	return &GocqlBatchAdapter{
		batch: s.Batch(gocqlBatchType),
	}
}

func (s *GocqlSessionAdapter) Close() {
	if s != nil && s.Session != nil {
		s.Session.Close()
	}
}

type GocqlQueryAdapter struct {
	q *gocql.Query
}

func (q *GocqlQueryAdapter) Exec() error {
	return q.q.Exec()
}

func (q *GocqlQueryAdapter) ExecContext(ctx context.Context) error {
	return q.q.ExecContext(ctx)
}

func (q *GocqlQueryAdapter) SetIdempotent(idempotent bool) {
	q.q.Idempotent(idempotent)
}

type GocqlBatchAdapter struct {
	batch *gocql.Batch
}

func (b *GocqlBatchAdapter) Query(stmt string, values ...any) {
	b.batch.Query(stmt, values...)
}

func (b *GocqlBatchAdapter) WithTimestamp(timestamp int64) {
	b.batch.WithTimestamp(timestamp)
}

func (b *GocqlBatchAdapter) Size() int {
	return b.batch.Size()
}

func (b *GocqlBatchAdapter) ExecuteBatch() error {
	return b.batch.Exec()
}

func (b *GocqlBatchAdapter) ExecuteBatchContext(ctx context.Context) error {
	return b.batch.ExecContext(ctx)
}

func (b *GocqlBatchAdapter) SetIdempotent(idempotent bool) {
	for i := range b.batch.Entries {
		b.batch.Entries[i].Idempotent = idempotent
	}
}

type idempotentSetter interface {
	SetIdempotent(bool)
}

func applyIdempotent(target any, idempotent bool) {
	if setter, ok := target.(idempotentSetter); ok {
		setter.SetIdempotent(idempotent)
	}
}

func execQueryWithContext(ctx context.Context, q Query) error {
	if cq, ok := q.(ContextQuery); ok {
		return cq.ExecContext(ctx)
	}
	return q.Exec()
}

func execBatchWithContext(ctx context.Context, b Batch) error {
	if cb, ok := b.(ContextBatch); ok {
		return cb.ExecuteBatchContext(ctx)
	}
	return b.ExecuteBatch()
}
