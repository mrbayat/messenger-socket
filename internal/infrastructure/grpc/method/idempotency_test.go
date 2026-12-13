package method

import (
	"testing"

	"github.com/stretchr/testify/assert"

	deviceeventstorev1 "socket-gateway-service/internal/infrastructure/grpc/gen/device_event_store/v1"
	devicesyncv1 "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
	groupmessagingv1 "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
	mediav1 "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
	messagestatev1 "socket-gateway-service/internal/infrastructure/grpc/gen/message_state/v1"
	useraccountv1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_account/v1"
	userdevicev1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_device/v1"
	userpresencev1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_presence/v1"
)

func TestIsIdempotent_KnownIdempotent(t *testing.T) {
	idempotentMethods := []string{
		userpresencev1.UserPresenceService_IsUserOnline_FullMethodName,
		userpresencev1.UserPresenceService_AreUsersOnline_FullMethodName,
		useraccountv1.UserAccountInternalService_GetUserPrivacySettings_FullMethodName,
		useraccountv1.UserAccountInternalService_GetUsersPrivacySettings_FullMethodName,
		useraccountv1.UserAccountInternalService_GetUserNotificationSettings_FullMethodName,
		groupmessagingv1.GroupInternalService_GetGroupMembers_FullMethodName,
		groupmessagingv1.GroupInternalService_ListUserGroups_FullMethodName,
		groupmessagingv1.GroupInternalService_GetUserGroupsVersion_FullMethodName,
		groupmessagingv1.GroupMessaging_SendGroupMessage_FullMethodName,
		groupmessagingv1.GroupMessaging_GetSenderKeys_FullMethodName,
		groupmessagingv1.GroupMessaging_GetGroupFence_FullMethodName,
		groupmessagingv1.GroupMessaging_PutSenderKeys_FullMethodName,
		groupmessagingv1.GroupMessaging_DeleteGroupMessage_FullMethodName,
		groupmessagingv1.GroupMessaging_HideGroupMessages_FullMethodName,
		groupmessagingv1.GroupMessaging_ClearGroupMessages_FullMethodName,
		groupmessagingv1.GroupMessaging_EditGroupMessage_FullMethodName,
		groupmessagingv1.GroupMessaging_GetGroupDevices_FullMethodName,
		groupmessagingv1.GroupMessaging_AckGroupMessageDelivered_FullMethodName,
		groupmessagingv1.GroupMessaging_AckGroupMessageRead_FullMethodName,
		groupmessagingv1.GroupMessaging_GetGroupMessageReceipts_FullMethodName,
		groupmessagingv1.GroupMessaging_SyncGroups_FullMethodName,
		devicesyncv1.DeviceSyncService_RequestBootstrap_FullMethodName,
		devicesyncv1.DeviceSyncService_AcceptBootstrap_FullMethodName,
		devicesyncv1.DeviceSyncService_AppendBatch_FullMethodName,
		devicesyncv1.DeviceSyncService_GetConversations_FullMethodName,
		devicesyncv1.DeviceSyncService_CompleteBootstrap_FullMethodName,
		devicesyncv1.DeviceSyncService_GetSessionInfo_FullMethodName,
		userdevicev1.UserDeviceService_CacheUserDevices_FullMethodName,
		deviceeventstorev1.DeviceEventStoreService_LoadBatch_FullMethodName,
		messagestatev1.ChatStateService_GetChatStates_FullMethodName,
		messagestatev1.ChatStateService_GetChatState_FullMethodName,
		messagestatev1.ChatStateService_DeleteChatState_FullMethodName,
		messagestatev1.ChatStateService_PinChatMessage_FullMethodName,
		messagestatev1.ChatStateService_UnpinChatMessage_FullMethodName,
		messagestatev1.ChatStateService_LockChat_FullMethodName,
		messagestatev1.ChatStateService_UnlockChat_FullMethodName,
		messagestatev1.ChatStateService_SetChatArchived_FullMethodName,
		messagestatev1.ChatStateService_SetChatPinned_FullMethodName,
		mediav1.MediaService_GetProducers_FullMethodName,
		mediav1.MediaService_CoturnConfig_FullMethodName,
		mediav1.MediaService_LeaveRoom_FullMethodName,
		mediav1.MediaService_EndRoom_FullMethodName,
		mediav1.MediaService_MuteProducer_FullMethodName,
		mediav1.MediaService_UnmuteProducer_FullMethodName,
		mediav1.MediaService_SetConsumerPreferredLayers_FullMethodName,
		mediav1.MediaService_RestartIce_FullMethodName,
	}
	for _, m := range idempotentMethods {
		assert.Truef(t, IsIdempotent(m), "%s should be idempotent", m)
	}
}

func TestIsIdempotent_KnownNonIdempotent(t *testing.T) {
	nonIdempotentMethods := []string{
		mediav1.MediaService_CreateRoom_FullMethodName,
		mediav1.MediaService_CreateWebRtcTransport_FullMethodName,
		mediav1.MediaService_ConnectWebRtcTransport_FullMethodName,
		mediav1.MediaService_Produce_FullMethodName,
		mediav1.MediaService_Consume_FullMethodName,
		deviceeventstorev1.DeviceEventStoreService_AppendBatch_FullMethodName,
	}
	for _, m := range nonIdempotentMethods {
		assert.Falsef(t, IsIdempotent(m), "%s must not be idempotent", m)
	}
}

func TestIsIdempotent_UnknownDefaultsFalse(t *testing.T) {
	assert.False(t, IsIdempotent("/unknown.Service/Method"))
	assert.False(t, IsIdempotent(""))
	assert.False(t, IsIdempotent("garbage"))
}

// The idempotent and nonIdempotent sets must be disjoint — a method
// classified in both would make the classification ambiguous.
func TestIdempotencyMapsDisjoint(t *testing.T) {
	for m := range idempotent {
		_, dup := nonIdempotent[m]
		assert.Falsef(t, dup, "%s appears in both idempotent and nonIdempotent", m)
	}
}
