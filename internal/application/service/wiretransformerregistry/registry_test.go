package wiretransformerregistry_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

func TestRegistry_RegisterAndGet(t *testing.T) {
	reg := wiretransformerregistry.New()
	m := wiretransformerregistry.Mapping{
		EventType:     deviceevent.EventTypeDirectMessageDelivered,
		DecodePayload: func(b []byte) (any, error) { return string(b), nil },
		Transformer:   func(deviceevent.DeviceEvent) any { return "wire" },
	}
	require.NoError(t, reg.Register(m))

	got, ok := reg.Get(deviceevent.EventTypeDirectMessageDelivered)
	assert.True(t, ok)
	assert.Equal(t, m.EventType, got.EventType)

	_, ok = reg.Get(deviceevent.EventType("unknown"))
	assert.False(t, ok)
}

func TestRegistry_Register_RejectsInvalid(t *testing.T) {
	reg := wiretransformerregistry.New()

	err := reg.Register(wiretransformerregistry.Mapping{
		EventType: "",
		DecodePayload: func([]byte) (any, error) { return nil, nil },
		Transformer:   func(deviceevent.DeviceEvent) any { return nil },
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty EventType")

	err = reg.Register(wiretransformerregistry.Mapping{
		EventType:     "e1",
		DecodePayload: nil,
		Transformer:   func(deviceevent.DeviceEvent) any { return nil },
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil DecodePayload")

	err = reg.Register(wiretransformerregistry.Mapping{
		EventType:     "e1",
		DecodePayload: func([]byte) (any, error) { return nil, nil },
		Transformer:   nil,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil Transformer")
}

func TestRegistry_Register_Duplicate_Fails(t *testing.T) {
	reg := wiretransformerregistry.New()
	m := wiretransformerregistry.Mapping{
		EventType:     "dup",
		DecodePayload: func([]byte) (any, error) { return nil, nil },
		Transformer:   func(deviceevent.DeviceEvent) any { return nil },
	}
	require.NoError(t, reg.Register(m))
	err := reg.Register(m)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate")
}

func TestRegistry_RegisterAll_StopsOnFirstFailure(t *testing.T) {
	reg := wiretransformerregistry.New()
	ok := wiretransformerregistry.Mapping{
		EventType:     "a",
		DecodePayload: func([]byte) (any, error) { return nil, nil },
		Transformer:   func(deviceevent.DeviceEvent) any { return nil },
	}
	bad := wiretransformerregistry.Mapping{EventType: "a"} // duplicate + nil funcs
	err := reg.RegisterAll([]wiretransformerregistry.Mapping{ok, bad})
	require.Error(t, err)

	_, found := reg.Get("a")
	assert.True(t, found)
}

func TestRegistry_DecodeRoundTrip(t *testing.T) {
	reg := wiretransformerregistry.New()
	decodeErr := errors.New("bad json")
	require.NoError(t, reg.Register(wiretransformerregistry.Mapping{
		EventType: "x",
		DecodePayload: func(b []byte) (any, error) {
			if string(b) == "bad" {
				return nil, decodeErr
			}
			return map[string]string{"v": string(b)}, nil
		},
		Transformer: func(e deviceevent.DeviceEvent) any { return e.DeviceSeq },
	}))

	m, ok := reg.Get("x")
	require.True(t, ok)
	v, err := m.DecodePayload([]byte("ok"))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"v": "ok"}, v)

	_, err = m.DecodePayload([]byte("bad"))
	assert.ErrorIs(t, err, decodeErr)
}
