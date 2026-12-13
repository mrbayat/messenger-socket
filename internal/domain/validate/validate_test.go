package validate_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/validate"
)

const validID = "018f1234-5678-7890-abcd-ef1234567890"

func TestRequired(t *testing.T) {
	assert.NoError(t, validate.Required("name", "x"))
	assert.EqualError(t, validate.Required("name", ""), "name: required")
}

func TestUUIDv7(t *testing.T) {
	assert.NoError(t, validate.UUIDv7("id", validID))
	assert.EqualError(t, validate.UUIDv7("id", ""), "id: required")

	for _, bad := range []string{
		"not-a-uuid",
		"018F1234-5678-7890-ABCD-EF1234567890",
		"550e8400-e29b-41d4-a716-446655440000",
		" " + validID,
	} {
		err := validate.UUIDv7("id", bad)
		require.Error(t, err, bad)
		assert.Contains(t, err.Error(), "id: must be a valid uuidv7")
		assert.Contains(t, err.Error(), bad)
	}
}

func TestTIMEUUID(t *testing.T) {
	const validV1 = "c232ab00-9414-11ec-b3c8-9f6bdeced846"
	assert.NoError(t, validate.TIMEUUID("id", validV1))
	assert.EqualError(t, validate.TIMEUUID("id", ""), "id: required")

	for _, bad := range []string{
		"not-a-uuid",
		"C232AB00-9414-11EC-B3C8-9F6BDECED846",
		validID,
		" " + validV1,
	} {
		err := validate.TIMEUUID("id", bad)
		require.Error(t, err, bad)
		assert.Contains(t, err.Error(), "id: must be a valid timeuuid")
		assert.Contains(t, err.Error(), bad)
	}
}

func TestOptionalUUIDv7(t *testing.T) {
	assert.NoError(t, validate.OptionalUUIDv7("id", ""))
	assert.NoError(t, validate.OptionalUUIDv7("id", validID))
	assert.Error(t, validate.OptionalUUIDv7("id", "bad"))
}

func TestOptionalTIMEUUID(t *testing.T) {
	const validV1 = "c232ab00-9414-11ec-b3c8-9f6bdeced846"
	assert.NoError(t, validate.OptionalTIMEUUID("id", ""))
	assert.NoError(t, validate.OptionalTIMEUUID("id", validV1))
	assert.Error(t, validate.OptionalTIMEUUID("id", "bad"))
	assert.Error(t, validate.OptionalTIMEUUID("id", validID))
}

func TestField(t *testing.T) {
	assert.NoError(t, validate.Field("chatId", nil))

	inner := errors.New("too long")
	err := validate.Field("chatId", inner)
	assert.EqualError(t, err, "chatId: too long")
	assert.ErrorIs(t, err, inner)
}
