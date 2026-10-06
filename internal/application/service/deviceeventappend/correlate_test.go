package deviceeventappend_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

type fakeStore struct {
	calls  [][]deviceeventstore.AppendEntry
	events []deviceeventstore.AppendedEvent
	err    error
}

func (f *fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	panic("LoadBatch must not be called")
}

func (f *fakeStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	f.calls = append(f.calls, entries)
	return f.events, f.err
}

func twoEntries() []deviceeventstore.AppendEntry {
	return []deviceeventstore.AppendEntry{
		{DeviceID: "d1", UserID: "u1", EventType: "E", Payload: []byte("{}")},
		{DeviceID: "d2", UserID: "u1", EventType: "E", Payload: []byte("{}")},
	}
}

func TestCorrelate_NoEntries_NoRPC(t *testing.T) {
	store := &fakeStore{}

	events, err := deviceeventappend.Correlate(context.Background(), store, nil)

	require.NoError(t, err)
	assert.Nil(t, events)
	assert.Empty(t, store.calls)
}

func TestCorrelate_Success_ReturnsEventsInOrder(t *testing.T) {
	want := []deviceeventstore.AppendedEvent{{DeviceID: "d1", DeviceSeq: 10}, {DeviceID: "d2", DeviceSeq: 3}}
	store := &fakeStore{events: want}
	entries := twoEntries()

	events, err := deviceeventappend.Correlate(context.Background(), store, entries)

	require.NoError(t, err)
	assert.Equal(t, want, events)
	require.Len(t, store.calls, 1, "one AppendBatch for all entries")
	assert.Equal(t, entries, store.calls[0])
}

func TestCorrelate_RPCError_Wrapped(t *testing.T) {
	rpcErr := errors.New("unavailable")
	store := &fakeStore{err: rpcErr}

	events, err := deviceeventappend.Correlate(context.Background(), store, twoEntries())

	assert.Nil(t, events)
	assert.ErrorIs(t, err, rpcErr)
	assert.EqualError(t, err, "append batch: unavailable")
}

func TestCorrelate_LengthMismatch_Error(t *testing.T) {
	store := &fakeStore{events: []deviceeventstore.AppendedEvent{{DeviceID: "d1", DeviceSeq: 1}}}

	events, err := deviceeventappend.Correlate(context.Background(), store, twoEntries())

	assert.Nil(t, events)
	assert.EqualError(t, err, "append batch returned 1 events for 2 entries")
}

func TestCorrelate_DeviceMismatch_Error(t *testing.T) {
	store := &fakeStore{events: []deviceeventstore.AppendedEvent{
		{DeviceID: "d1", DeviceSeq: 1},
		{DeviceID: "dX", DeviceSeq: 2},
	}}

	events, err := deviceeventappend.Correlate(context.Background(), store, twoEntries())

	assert.Nil(t, events)
	assert.EqualError(t, err, `append batch event 1 is for device "dX", want "d2"`)
}
