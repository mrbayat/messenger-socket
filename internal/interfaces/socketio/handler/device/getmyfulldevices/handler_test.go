package getmyfulldevices

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"socket-gateway-service/internal/domain/userdevice"
)

func TestFilterWebDevices_KeepsOnlyWeb(t *testing.T) {
	in := []userdevice.UserDeviceInfo{
		{DeviceID: "w1", Platform: "Web"},
		{DeviceID: "a1", Platform: "Android"},
		{DeviceID: "w2", Platform: "web"},
		{DeviceID: "w3", Platform: " WEB "},
		{DeviceID: "i1", Platform: "iOS"},
		{DeviceID: "e1", Platform: ""},
	}

	got := filterWebDevices(in)

	ids := make([]string, len(got))
	for i, d := range got {
		ids[i] = d.DeviceID
	}
	assert.Equal(t, []string{"w1", "w2", "w3"}, ids)
}

func TestFilterWebDevices_NilAndNoMatchReturnEmptyNonNil(t *testing.T) {
	got := filterWebDevices(nil)
	assert.NotNil(t, got)
	assert.Empty(t, got)

	got = filterWebDevices([]userdevice.UserDeviceInfo{{DeviceID: "a1", Platform: "Android"}})
	assert.NotNil(t, got)
	assert.Empty(t, got)
}
