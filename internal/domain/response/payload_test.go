package response

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResponsePayloadMarshalWithTypedData(t *testing.T) {
	type body struct {
		CallRoomID string `json:"callRoomId"`
	}
	p := ResponsePayload[body]{
		Event:  "CALL_RINGING",
		Status: StatusSuccess,
		Data:   body{CallRoomID: "room1"},
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"event":"CALL_RINGING"`)
	assert.Contains(t, s, `"status":"success"`)
	assert.Contains(t, s, `"data":{"callRoomId":"room1"}`)
}

func TestResponsePayloadWrapsErrorPayload(t *testing.T) {
	p := ResponsePayload[ErrorPayload]{
		Event:  "BAD_REQUEST",
		Status: StatusError,
		Data:   ErrBadRequest,
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)

	var decoded ResponsePayload[ErrorPayload]
	require.NoError(t, json.Unmarshal(raw, &decoded))
	assert.Equal(t, "BAD_REQUEST", decoded.Event)
	assert.Equal(t, StatusError, decoded.Status)
	assert.Equal(t, "BAD_REQUEST", decoded.Data.Code)
}

func TestResponsePayloadNilPointerDataOmitted(t *testing.T) {
	type body struct {
		X string `json:"x"`
	}
	p := ResponsePayload[*body]{
		Event:  "HEARTBEAT_ACK",
		Status: StatusSuccess,
		Data:   nil,
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	// omitempty on a nil pointer drops the data field entirely.
	assert.NotContains(t, string(raw), `"data"`)
}

func TestResponsePayloadEventName(t *testing.T) {
	p := ResponsePayload[int]{Event: "CALL_RINGING", Status: StatusSuccess, Data: 1}
	assert.Equal(t, "CALL_RINGING", p.EventName())
	assert.Equal(t, "CALL_RINGING", (&p).EventName())
	assert.Equal(t, "", ResponsePayload[int]{}.EventName())
}

func TestResponsePayloadEmptyStructData(t *testing.T) {
	p := ResponsePayload[struct{}]{
		Event:  "HEARTBEAT_ACK",
		Status: StatusSuccess,
		Data:   struct{}{},
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	// An empty struct with omitempty still serialises as {} (omitempty has
	// no effect on struct types) — documents the current behaviour.
	assert.Contains(t, string(raw), `"data":{}`)
}
