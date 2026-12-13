package couchbase

import (
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/stretchr/testify/assert"
)

func TestEventConstructors(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	m := NewMutateEvent([]byte("k1"), []byte(`{"a":1}`), "orders", now, 10, 2)
	assert.True(t, m.IsMutated)
	assert.False(t, m.IsDeleted)
	assert.False(t, m.IsExpired)
	assert.Equal(t, "orders", m.CollectionName)
	assert.Equal(t, uint64(10), m.Cas)
	assert.Equal(t, uint16(2), m.VbID)

	d := NewDeleteEvent([]byte("k2"), nil, "orders", now, 11, 3)
	assert.True(t, d.IsDeleted)
	assert.False(t, d.IsMutated)

	e := NewExpireEvent([]byte("k3"), nil, "orders", now, 12, 4)
	assert.True(t, e.IsExpired)
	assert.False(t, e.IsMutated)

	params := EventParams{
		ScopeName:      "shop",
		CollectionName: "orders",
		EventTime:      now,
		Key:            []byte("k4"),
		Value:          []byte(`{"x":2}`),
		Cas:            99,
		SeqNo:          55,
		RevNo:          7,
		VbUuid:         gocbcore.VbUUID(12345),
		VbID:           8,
	}

	mp := NewMutateEventWithParams(params)
	assert.True(t, mp.IsMutated)
	assert.Equal(t, "shop", mp.ScopeName)
	assert.Equal(t, uint64(55), mp.SeqNo)
	assert.Equal(t, uint64(7), mp.RevNo)
	assert.Equal(t, gocbcore.VbUUID(12345), mp.VbUuid)

	dp := NewDeleteEventWithParams(params)
	assert.True(t, dp.IsDeleted)
	assert.Equal(t, "shop", dp.ScopeName)

	ep := NewExpireEventWithParams(params)
	assert.True(t, ep.IsExpired)
	assert.Equal(t, "shop", ep.ScopeName)
}
