package syncdevicebootstrapsessioninfovalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/syncdevicebootstrapsessioninfovalidator"
)

const validDeviceID = "018f1234-5678-7890-abcd-ef1234567890"

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapsessioninfovalidator.NewService()
	err := svc.Validate(syncdevicebootstrapsessioninfovalidator.Payload{DeviceID: validDeviceID})
	assert.NoError(t, err)
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := syncdevicebootstrapsessioninfovalidator.NewService()

	cases := []struct {
		name     string
		payload  syncdevicebootstrapsessioninfovalidator.Payload
		contains string
	}{
		{
			name:     "missing_device_id",
			payload:  syncdevicebootstrapsessioninfovalidator.Payload{},
			contains: "deviceId: required",
		},
		{
			name:     "invalid_device_id",
			payload:  syncdevicebootstrapsessioninfovalidator.Payload{DeviceID: "not-uuid"},
			contains: "deviceId: must be a valid uuidv7",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
