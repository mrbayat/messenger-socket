package response

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	domain "socket-gateway-service/internal/domain/response"
)

type samplePayload struct {
	Message string `json:"message"`
}

func TestSuccess(t *testing.T) {
	got := Success("EVENT", samplePayload{Message: "hi"})
	assert.Equal(t, "EVENT", got.Event)
	assert.Equal(t, domain.StatusSuccess, got.Status)
	assert.Equal(t, samplePayload{Message: "hi"}, got.Data)
}

func TestError(t *testing.T) {
	got := Error("EVENT", samplePayload{Message: "boom"})
	assert.Equal(t, domain.StatusError, got.Status)
	assert.Equal(t, samplePayload{Message: "boom"}, got.Data)
}

func TestInfo(t *testing.T) {
	got := Info("EVENT", 42)
	assert.Equal(t, domain.StatusInfo, got.Status)
	assert.Equal(t, 42, got.Data)
}

func TestWarning(t *testing.T) {
	got := Warning("EVENT", "careful")
	assert.Equal(t, domain.StatusWarning, got.Status)
	assert.Equal(t, "careful", got.Data)
}

func TestSuccessEmpty_MarshalsToEmptyObject(t *testing.T) {
	got := SuccessEmpty("HEARTBEAT_ACK")
	assert.Equal(t, "HEARTBEAT_ACK", got.Event)
	assert.Equal(t, domain.StatusSuccess, got.Status)

	// Empty data must serialise as `{}` (present, not omitted) so clients
	// can rely on the field.
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, `{"event":"HEARTBEAT_ACK","status":"success","data":{}}`, string(raw))
}

func TestErrorEmpty_MarshalsToEmptyObject(t *testing.T) {
	got := ErrorEmpty("SOME_ERROR")
	assert.Equal(t, domain.StatusError, got.Status)

	raw, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, `{"event":"SOME_ERROR","status":"error","data":{}}`, string(raw))
}

func TestBuilders_JSONShape(t *testing.T) {
	raw, err := json.Marshal(Success("MSG", samplePayload{Message: "hello"}))
	require.NoError(t, err)
	assert.JSONEq(t, `{"event":"MSG","status":"success","data":{"message":"hello"}}`, string(raw))
}
