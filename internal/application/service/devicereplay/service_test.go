package devicereplay_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/devicereplay"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

const (
	testDeviceID = "dev-1"

	typeOK       = deviceevent.EventType("OK_EVENT")
	typeBadJSON  = deviceevent.EventType("DECODE_FAILS")
	typeNilWire  = deviceevent.EventType("NIL_WIRE")
	typeUnknown  = "NOT_REGISTERED"
	secretMarker = "secret-ciphertext"
)

type fakeStore struct {
	result port.LoadBatchResult
	err    error
}

func (f *fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return f.result, f.err
}

func (f *fakeStore) AppendBatch(context.Context, []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	panic("AppendBatch must not be called by devicereplay")
}

func newService(t *testing.T, store *fakeStore) *devicereplay.Service {
	t.Helper()
	wire := func(env deviceevent.DeviceEvent) any { return env.DeviceSeq }
	registry := wiretransformerregistry.New()
	require.NoError(t, registry.RegisterAll([]wiretransformerregistry.Mapping{
		{
			EventType:     typeOK,
			DecodePayload: func(b []byte) (any, error) { return string(b), nil },
			Transformer:   wire,
		},
		{
			EventType:     typeBadJSON,
			DecodePayload: func([]byte) (any, error) { return nil, errors.New("unexpected end of JSON input") },
			Transformer:   wire,
		},
		{
			EventType:     typeNilWire,
			DecodePayload: func(b []byte) (any, error) { return string(b), nil },
			Transformer:   func(deviceevent.DeviceEvent) any { return nil },
		},
	}))
	return devicereplay.NewService(store, registry)
}

func row(seq int64, eventType string) deviceeventstore.Entity {
	return deviceeventstore.Entity{
		DeviceID:  testDeviceID,
		DeviceSeq: seq,
		EventType: eventType,
		Payload:   []byte(secretMarker),
		CreatedAt: time.UnixMilli(1_700_000_000_000),
	}
}

// captureLogs routes the default slog logger into a buffer and
// returns a func that yields every record as a decoded map.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []map[string]any {
		assert.NotContains(t, buf.String(), secretMarker, "payload must never be logged")
		var out []map[string]any
		sc := bufio.NewScanner(bytes.NewReader(buf.Bytes()))
		for sc.Scan() {
			var rec map[string]any
			require.NoError(t, json.Unmarshal(sc.Bytes(), &rec))
			out = append(out, rec)
		}
		return out
	}
}

func skipReasons(t *testing.T, logs []map[string]any) map[float64]string {
	t.Helper()
	out := map[float64]string{}
	for _, rec := range logs {
		if rec["msg"] != "devicereplay: skipping unreplayable row" {
			continue
		}
		assert.Equal(t, "ERROR", rec["level"])
		assert.Equal(t, testDeviceID, rec["deviceId"])
		assert.NotEmpty(t, rec["eventType"])
		assert.NotEmpty(t, rec["error"])
		out[rec["deviceSeq"].(float64)] = rec["reason"].(string)
	}
	return out
}

func TestLoadBatch_SkipsEachRowLevelFailureAndKeepsNeighbours(t *testing.T) {
	cases := []struct {
		name    string
		badType string
		reason  string
	}{
		{"registry miss", typeUnknown, "registry_miss"},
		{"decode error", string(typeBadJSON), "decode_error"},
		{"nil transformer output", string(typeNilWire), "nil_transformer_output"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			store := &fakeStore{result: port.LoadBatchResult{
				Events:  []deviceeventstore.Entity{row(5, string(typeOK)), row(6, tc.badType), row(7, string(typeOK))},
				NextSeq: 7,
				HasMore: true,
			}}

			batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 4)
			require.NoError(t, err)

			assert.Equal(t, []any{int64(5), int64(7)}, batch.Events, "valid rows before and after are kept")
			assert.Equal(t, 1, batch.Skipped)
			assert.Equal(t, int64(7), batch.NextSeq)
			assert.True(t, batch.HasMore)

			recs := logs()
			assert.Equal(t, map[float64]string{6: tc.reason}, skipReasons(t, recs))
			for _, rec := range recs {
				if rec["deviceSeq"] == float64(6) {
					assert.Equal(t, tc.badType, rec["eventType"])
				}
			}
		})
	}
}

func TestLoadBatch_SkippedCountsEveryBadRow(t *testing.T) {
	logs := captureLogs(t)
	store := &fakeStore{result: port.LoadBatchResult{
		Events: []deviceeventstore.Entity{
			row(1, typeUnknown), row(2, string(typeOK)), row(3, string(typeBadJSON)),
			row(4, string(typeNilWire)), row(5, string(typeOK)),
		},
		NextSeq: 5,
	}}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 0)
	require.NoError(t, err)

	assert.Equal(t, []any{int64(2), int64(5)}, batch.Events)
	assert.Equal(t, 3, batch.Skipped)
	assert.Equal(t, map[float64]string{1: "registry_miss", 3: "decode_error", 4: "nil_transformer_output"},
		skipReasons(t, logs()))
}

func TestLoadBatch_NextSeqCoversTrailingSkippedRow(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{row(10, string(typeOK)), row(11, string(typeBadJSON))},
		NextSeq: 11,
		HasMore: true,
	}}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 9)
	require.NoError(t, err)
	assert.Equal(t, int64(11), batch.NextSeq, "cursor moves past the skipped last row")
}

func TestLoadBatch_NextSeqGuardRaisesLowUpstreamCursor(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{row(20, string(typeOK)), row(22, string(typeBadJSON)), row(21, string(typeOK))},
		NextSeq: 20,
		HasMore: true,
	}}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 19)
	require.NoError(t, err)
	assert.Equal(t, int64(22), batch.NextSeq, "never below the highest row seq of the page")
}

func TestLoadBatch_NextSeqGuardKeepsHigherUpstreamCursor(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{row(30, string(typeOK))},
		NextSeq: 35,
	}}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 29)
	require.NoError(t, err)
	assert.Equal(t, int64(35), batch.NextSeq)
}

func TestLoadBatch_AllRowsSkippedWithMorePages(t *testing.T) {
	captureLogs(t)
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{row(41, typeUnknown), row(42, string(typeBadJSON))},
		NextSeq: 42,
		HasMore: true,
	}}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 40)
	require.NoError(t, err)
	assert.NotNil(t, batch.Events)
	assert.Empty(t, batch.Events)
	assert.Equal(t, 2, batch.Skipped)
	assert.Equal(t, int64(42), batch.NextSeq, "cursor moves forward past the skipped page")
	assert.True(t, batch.HasMore)
}

func TestLoadBatch_EmptyPageKeepsEmptyTailContract(t *testing.T) {
	batch, err := newService(t, &fakeStore{}).LoadBatch(context.Background(), testDeviceID, 12)
	require.NoError(t, err)
	assert.Empty(t, batch.Events)
	assert.Zero(t, batch.Skipped)
	assert.Equal(t, int64(12), batch.NextSeq, "unset upstream cursor echoes afterSeq")
}

func TestLoadBatch_StoreErrorStillFails(t *testing.T) {
	boom := errors.New("rpc error: code = Unavailable")
	store := &fakeStore{
		err: boom,
		result: port.LoadBatchResult{
			Events: []deviceeventstore.Entity{row(1, typeUnknown)},
		},
	}

	batch, err := newService(t, store).LoadBatch(context.Background(), testDeviceID, 0)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, devicereplay.Batch{}, batch, "transport failure is never turned into a skipped batch")
}
