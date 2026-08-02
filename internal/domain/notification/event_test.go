package notification

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidate(t *testing.T) {
	validPayload := map[string]interface{}{"chatId": "c1"}

	tests := []struct {
		name    string
		data    *NotificationEventData
		wantErr bool
		errText string
	}{
		{
			name:    "nil_event",
			data:    nil,
			wantErr: true,
			errText: "notification event is nil",
		},
		{
			name: "empty_notification_type",
			data: &NotificationEventData{
				NotificationType: "",
				UserIDs:          []string{"u1"},
				Payload:          validPayload,
			},
			wantErr: true,
			errText: "notificationType is required",
		},
		{
			name: "nil_user_ids",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          nil,
				Payload:          validPayload,
			},
			wantErr: true,
			errText: "userIds must contain at least one user",
		},
		{
			name: "empty_user_ids_slice",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          []string{},
				Payload:          validPayload,
			},
			wantErr: true,
			errText: "userIds must contain at least one user",
		},
		{
			name: "empty_user_id_entry_first",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          []string{"", "u2"},
				Payload:          validPayload,
			},
			wantErr: true,
			errText: "userIds[0] is empty",
		},
		{
			name: "empty_user_id_entry_middle",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          []string{"u1", "", "u3"},
				Payload:          validPayload,
			},
			wantErr: true,
			errText: "userIds[1] is empty",
		},
		{
			name: "nil_payload",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          []string{"u1"},
				Payload:          nil,
			},
			wantErr: true,
			errText: "payload is required",
		},
		{
			name: "valid_single_user",
			data: &NotificationEventData{
				NotificationType: TypeChatDirectNew,
				UserIDs:          []string{"u1"},
				Payload:          validPayload,
			},
			wantErr: false,
		},
		{
			name: "valid_multiple_users_empty_payload_map",
			data: &NotificationEventData{
				NotificationType: TypeCallIncoming,
				UserIDs:          []string{"u1", "u2"},
				Payload:          map[string]interface{}{},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(tt.data)
			if tt.wantErr {
				require.Error(t, err)
				assert.EqualError(t, err, tt.errText)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
