// Package method is the single source of truth for which outbound gRPC
// methods are IDEMPOTENT (safe to retry freely) versus NON-IDEMPOTENT
// (retry only when the failure proves the request never reached the
// server). The retry interceptor consults IsIdempotent to decide, per
// call, whether a retriable status code may actually be retried.
//
// WHY A CENTRAL CLASSIFIER: idempotency is a property of the RPC's
// server-side semantics, not a runtime tunable — so it is declared in
// code, not env. Keeping it in one place (rather than a flag threaded
// through each client adapter) means the retry interceptor stays generic
// and the full picture is auditable in a single file. It is keyed on the
// generated *_FullMethodName string constants so a rename in the proto
// surfaces as a compile error here.
//
// IMPORT DIRECTION: this package imports only the generated gen/*
// packages (which import nothing from the gateway), so nothing that
// imports it — retry, manager — can create a cycle.
package method

import (
	deviceeventstorev1 "socket-gateway-service/internal/infrastructure/grpc/gen/device_event_store/v1"
	devicesyncv1 "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
	groupmessagingv1 "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
	mediav1 "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
	messagestatev1 "socket-gateway-service/internal/infrastructure/grpc/gen/message_state/v1"
	useraccountv1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_account/v1"
	userdevicev1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_device/v1"
	userpresencev1 "socket-gateway-service/internal/infrastructure/grpc/gen/user_presence/v1"
)

// idempotent lists every full-method name that is safe to retry on any
// retriable status code. Reads and naturally-idempotent mutations
// (heartbeat refresh, mark-offline, populate-cache, mute/unmute keyed by
// id) belong here.
var idempotent = map[string]struct{}{
	// user_presence — read RPCs.
	userpresencev1.UserPresenceService_IsUserOnline_FullMethodName:   {},
	userpresencev1.UserPresenceService_AreUsersOnline_FullMethodName: {},

	// user_account — read-only lookups.
	useraccountv1.UserAccountInternalService_GetUserPrivacySettings_FullMethodName:      {},
	useraccountv1.UserAccountInternalService_GetUsersPrivacySettings_FullMethodName:     {},
	useraccountv1.UserAccountInternalService_GetUserNotificationSettings_FullMethodName: {},

	// group — GroupInternalService reads (no membership gate; s2s).
	groupmessagingv1.GroupInternalService_GetGroupMembers_FullMethodName:      {},
	groupmessagingv1.GroupInternalService_ListUserGroups_FullMethodName:       {},
	groupmessagingv1.GroupInternalService_GetUserGroupsVersion_FullMethodName: {},

	// group_messaging — reads and mutations with server-side
	// idempotency keys (send/edit/delete/put); Get* and SyncGroups are
	// pure reads; HideGroupMessages and ClearGroupMessages are
	// Cassandra upserts of the same PK (Clear is forward-only). Ack
	// delivered/read set delivered_at / read_at once (Applied false on
	// replay).
	groupmessagingv1.GroupMessaging_SendGroupMessage_FullMethodName:          {},
	groupmessagingv1.GroupMessaging_GetSenderKeys_FullMethodName:             {},
	groupmessagingv1.GroupMessaging_GetGroupFence_FullMethodName:             {},
	groupmessagingv1.GroupMessaging_PutSenderKeys_FullMethodName:             {},
	groupmessagingv1.GroupMessaging_DeleteGroupMessage_FullMethodName:        {},
	groupmessagingv1.GroupMessaging_HideGroupMessages_FullMethodName:         {},
	groupmessagingv1.GroupMessaging_ClearGroupMessages_FullMethodName:        {},
	groupmessagingv1.GroupMessaging_EditGroupMessage_FullMethodName:          {},
	groupmessagingv1.GroupMessaging_GetGroupDevices_FullMethodName:           {},
	groupmessagingv1.GroupMessaging_AckGroupMessageDelivered_FullMethodName:  {},
	groupmessagingv1.GroupMessaging_AckGroupMessageRead_FullMethodName:       {},
	groupmessagingv1.GroupMessaging_GetGroupMessageReceipts_FullMethodName:   {},
	groupmessagingv1.GroupMessaging_SyncGroups_FullMethodName:                {},
	groupmessagingv1.GroupMessaging_SyncSenderReceiptStatuses_FullMethodName: {},

	// device_sync — RequestBootstrap reuses the existing session;
	// AcceptBootstrap is a no-op the second time; AppendBatch answers
	// DUPLICATE for a repeated batch_index; GetConversations and
	// GetSessionInfo are reads; CompleteBootstrap answers
	// already_completed on replay.
	devicesyncv1.DeviceSyncService_RequestBootstrap_FullMethodName:  {},
	devicesyncv1.DeviceSyncService_AcceptBootstrap_FullMethodName:   {},
	devicesyncv1.DeviceSyncService_AppendBatch_FullMethodName:       {},
	devicesyncv1.DeviceSyncService_GetConversations_FullMethodName:  {},
	devicesyncv1.DeviceSyncService_CompleteBootstrap_FullMethodName: {},
	devicesyncv1.DeviceSyncService_GetSessionInfo_FullMethodName:    {},

	// user_device (signal-keys UserDeviceService) — populate-cache is
	// idempotent by userID.
	userdevicev1.UserDeviceService_CacheUserDevices_FullMethodName: {},

	// device_event_store — LoadBatch is a pure read (cursor pagination).
	deviceeventstorev1.DeviceEventStoreService_LoadBatch_FullMethodName: {},

	// message_state — ChatStateService reads, and mutations where a
	// retry of the same arguments is success (delete already-gone,
	// pin already-pinned, unpin already-absent).
	messagestatev1.ChatStateService_GetChatStates_FullMethodName:    {},
	messagestatev1.ChatStateService_GetChatState_FullMethodName:     {},
	messagestatev1.ChatStateService_DeleteChatState_FullMethodName:  {},
	messagestatev1.ChatStateService_PinChatMessage_FullMethodName:   {},
	messagestatev1.ChatStateService_UnpinChatMessage_FullMethodName: {},
	messagestatev1.ChatStateService_LockChat_FullMethodName:         {},
	messagestatev1.ChatStateService_UnlockChat_FullMethodName:       {},
	messagestatev1.ChatStateService_SetChatArchived_FullMethodName:  {},
	messagestatev1.ChatStateService_SetChatPinned_FullMethodName:    {},

	// media — reads and idempotent mutations.
	mediav1.MediaService_GetProducers_FullMethodName:               {},
	mediav1.MediaService_CoturnConfig_FullMethodName:               {},
	mediav1.MediaService_LeaveRoom_FullMethodName:                  {},
	mediav1.MediaService_EndRoom_FullMethodName:                    {},
	mediav1.MediaService_MuteProducer_FullMethodName:               {},
	mediav1.MediaService_UnmuteProducer_FullMethodName:             {},
	mediav1.MediaService_SetConsumerPreferredLayers_FullMethodName: {},
	mediav1.MediaService_RestartIce_FullMethodName:                 {},
}

// nonIdempotent lists methods that create or mutate server-side resources
// in a way where a duplicate delivery is harmful. These are retried ONLY
// on codes.Unavailable (connection-level: the request almost certainly
// never reached the server), never on DeadlineExceeded or other codes
// where the server may already have applied the effect.
//
// Listed explicitly (not "everything not in idempotent") so a newly
// generated RPC is caught by the coverage test until a human classifies
// it, rather than silently defaulting to a retry policy nobody chose.
var nonIdempotent = map[string]struct{}{
	mediav1.MediaService_CreateRoom_FullMethodName:             {},
	mediav1.MediaService_CreateWebRtcTransport_FullMethodName:  {},
	mediav1.MediaService_ConnectWebRtcTransport_FullMethodName: {},
	mediav1.MediaService_Produce_FullMethodName:                {},
	mediav1.MediaService_Consume_FullMethodName:                {},

	// device_event_store — AppendBatch allocates device_seq. Its
	// idempotency_key is optional in the store contract (DIRECT_MESSAGE_SEND
	// sets it, edit and the delete syncs do not), so a retry is only provably
	// safe for callers that set it; keep the conservative Unavailable-only
	// policy.
	deviceeventstorev1.DeviceEventStoreService_AppendBatch_FullMethodName: {},
}

// IsIdempotent reports whether fullMethod (e.g.
// "/media.MediaService/Produce") is safe to retry on any retriable status
// code. Unknown methods return false — the conservative default that
// limits an unclassified new RPC to connection-level (Unavailable-only)
// retries.
func IsIdempotent(fullMethod string) bool {
	_, ok := idempotent[fullMethod]
	return ok
}
