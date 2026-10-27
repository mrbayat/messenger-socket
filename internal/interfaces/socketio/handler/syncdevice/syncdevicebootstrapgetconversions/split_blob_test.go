package syncdevicebootstrapgetconversions

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSplitBatchBlob_LegacyArray(t *testing.T) {
	convs, state := splitBatchBlob([]byte(`[{"conversationId":"c1"}]`))
	assert.JSONEq(t, `[{"conversationId":"c1"}]`, string(convs))
	assert.Nil(t, state)
}

func TestSplitBatchBlob_Empty(t *testing.T) {
	convs, state := splitBatchBlob(nil)
	assert.JSONEq(t, `[]`, string(convs))
	assert.Nil(t, state)
}

func TestSplitBatchBlob_WrappedWithClientState(t *testing.T) {
	raw := `{"conversations":[{"conversationId":"c1"}],"clientState":{"folders":"YWJj","lockState":"YWJj"}}`
	convs, state := splitBatchBlob([]byte(raw))
	assert.JSONEq(t, `[{"conversationId":"c1"}]`, string(convs))
	require.NotNil(t, state)
	assert.JSONEq(t, `{"folders":"YWJj","lockState":"YWJj"}`, string(state))
}

func TestSplitBatchBlob_WrappedWithoutClientState(t *testing.T) {
	raw := `{"conversations":[]}`
	convs, state := splitBatchBlob([]byte(raw))
	assert.JSONEq(t, `[]`, string(convs))
	assert.Nil(t, state)
}
