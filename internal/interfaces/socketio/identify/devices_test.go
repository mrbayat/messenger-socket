package identify

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/userdevicequery"
)

type otherDevicesCall struct {
	userID, excludedDeviceID string
}

// fakeUserDeviceQuery implements only GetOtherUserDeviceIDs; any other
// method hits the nil embedded interface and panics.
type fakeUserDeviceQuery struct {
	userdevicequery.UserDeviceQueryService

	ids   []string
	err   error
	calls []otherDevicesCall
}

func (f *fakeUserDeviceQuery) GetOtherUserDeviceIDs(_ context.Context, userID, excludedDeviceID string) ([]string, error) {
	f.calls = append(f.calls, otherDevicesCall{userID: userID, excludedDeviceID: excludedDeviceID})
	return f.ids, f.err
}

func TestFetchOtherDevices_PassesThrough(t *testing.T) {
	q := &fakeUserDeviceQuery{ids: []string{"device-3", "device-2"}}

	got := fetchOtherDevices(context.Background(), q, "user-1", "device-1")

	assert.Equal(t, []string{"device-3", "device-2"}, got)
	require.Len(t, q.calls, 1)
	assert.Equal(t, otherDevicesCall{userID: "user-1", excludedDeviceID: "device-1"}, q.calls[0])
}

func TestFetchOtherDevices_NilBecomesEmpty(t *testing.T) {
	got := fetchOtherDevices(context.Background(), &fakeUserDeviceQuery{}, "user-1", "device-1")

	require.NotNil(t, got)
	assert.Empty(t, got)
}

func TestFetchOtherDevices_ErrorBecomesEmpty(t *testing.T) {
	q := &fakeUserDeviceQuery{ids: []string{"device-2"}, err: errors.New("redis down")}

	got := fetchOtherDevices(context.Background(), q, "user-1", "device-1")

	require.NotNil(t, got)
	assert.Empty(t, got)
}
