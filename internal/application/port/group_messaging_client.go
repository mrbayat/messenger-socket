package port

import (
	"context"

	"socket-gateway-service/internal/domain/groupmessaging"
)

// GroupMessagingClient is the application-side abstraction over
// group-messaging-service's GroupMessaging RPCs (s2s, x-api-key).
// Methods take and return domain types so use cases never import the
// generated protobuf package — that translation is the infrastructure
// adapter's job.
//
// CONTRACT CHOICE: this port deliberately uses CLEAN GO TYPES rather
// than exposing generated protobuf request/response structs. Same
// convention as GroupInternalClient / UserDeviceCacheClient. Media is
// the exception; this client is not Media-shaped.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates. The infrastructure adapter also applies a per-service
// default timeout from grpc.group_messaging.timeout (via withTimeout)
// so callers without their own deadline still get one.
//
// Errors wrap port.ErrGRPC* via MapError, except roster fence mismatch
// which is *groupmessaging.FenceMismatchError (SendGroupMessage,
// PutSenderKeys, EditGroupMessage). GetSenderKeys misses are not
// errors — omitted keys simply do not appear in Keys.
//
// GetGroupFence requires userID and deviceID (session identity in the
// request body after x-api-key auth). GMS upserts that device into
// group_devices after the membership check so the returned deviceHash
// includes it. GMS returns FailedPrecondition (GROUP_NOT_FOUND, no
// RosterFence detail) for a missing group_state and PermissionDenied
// (NOT_GROUP_MEMBER) when the caller is not an active member.
// Fence-mismatch FailedPrecondition still carries a RosterFence
// detail and becomes FenceMismatchError (send/keys/edit).
//
// RegisterGroupDevice / GetGroupDevices share GetGroupFence's miss
// surface (ErrGRPCFailedPrecondition / ErrGRPCPermissionDenied). They
// are not send-path fence checks. GetGroupDevices with an empty list
// is success: Devices is [], not an error.
//
// DeleteGroupMessage is a batch (1..30 targets). A missing target or a
// control-row target is an item Error on success, not an RPC error, so
// NotFound is not used. If any body in the batch is not the caller's,
// the whole call fails with ErrGRPCPermissionDenied before any write.
//
// HideGroupMessages is delete-for-me: it stores personal hide rows for
// userID and never touches the message rows. No owner check, no fence,
// no existence check — unknown or foreign ids are valid hides. Only
// InvalidArgument is a client fault.
//
// ClearGroupMessages is clear-chat-for-me: GMS mints and stores one
// forward-only watermark for userID in the group and echoes it. No owner
// check, no fence, no existence check. Only InvalidArgument is a client
// fault.
//
// MarkGroupRead is the client-supplied forward-only read watermark for
// userID in one group. The response is the stored watermark (which may
// differ from the submission when that id was not newer). No owner
// check, no fence, no existence check. Only InvalidArgument is a client
// fault.
//
// GetGroupUnread derives, at read time, how many messages sit above
// userID's floor in each requested group. It writes nothing. A group
// userID is not an active member of is omitted from the response rather
// than erroring, so the response can be shorter than the request. The
// batch size is capped by config (group_messaging.max_unread_groups).
// Only InvalidArgument is a client fault.
//
// ListGroupMessages returns one newest-first page of the raw timeline
// for userID in one group. It writes nothing. Unknown, non-member, and
// destroyed groups are a miss (FailedPrecondition GROUP_NOT_FOUND),
// not an empty page. Limit 0 means the GMS default. Only
// InvalidArgument is a client fault; a miss is FailedPrecondition.
//
// AckGroupMessageDelivered / AckGroupMessageRead are per-message
// receipt upserts for userID (recipient / reader). Item-level errors
// ride on the success response; Applied is true only on first write.
// GetGroupMessageReceipts is a sender-only read of who delivered or
// read one body message. Members who never acknowledged are omitted.
//
// CURRENT CONSUMERS: getgroupfence (group:fence → GetGroupFence),
// sendgroupmessage (group:send:message → SendGroupMessage),
// getsenderkeys (group:keys:get → GetSenderKeys),
// putsenderkeys (group:keys:put → PutSenderKeys),
// registergroupdevice (group:devices:register → RegisterGroupDevice),
// getgroupdevices (group:devices:get → GetGroupDevices),
// deletegroupmessage (group:delete:message → DeleteGroupMessage),
// hidegroupmessage (group:delete:message:me → HideGroupMessages),
// editgroupmessage (group:edit:message → EditGroupMessage),
// cleargroupmessages (group:clear:chat → ClearGroupMessages),
// markgroupread (group:read:mark → MarkGroupRead),
// getgroupunread (group:unread:get → GetGroupUnread),
// listgroupmessages (group:messages:list → ListGroupMessages),
// ackgroupmessagedelivered (group:message:delivered → AckGroupMessageDelivered),
// ackgroupmessageread (group:message:read → AckGroupMessageRead), and
// getgroupmessageinfo (group:message:info → GetGroupMessageReceipts).
type GroupMessagingClient interface {
	SendGroupMessage(ctx context.Context, req groupmessaging.SendRequest) (groupmessaging.SendResponse, error)
	GetSenderKeys(ctx context.Context, req groupmessaging.GetSenderKeysRequest) (groupmessaging.GetSenderKeysResponse, error)
	GetGroupFence(ctx context.Context, groupID, userID, deviceID string) (groupmessaging.RosterFence, error)
	PutSenderKeys(ctx context.Context, req groupmessaging.PutSenderKeysRequest) (groupmessaging.PutSenderKeysResponse, error)
	DeleteGroupMessage(ctx context.Context, req groupmessaging.DeleteRequest) (groupmessaging.DeleteResponse, error)
	HideGroupMessages(ctx context.Context, req groupmessaging.HideRequest) (groupmessaging.HideResponse, error)
	ClearGroupMessages(ctx context.Context, req groupmessaging.ClearRequest) (groupmessaging.ClearResponse, error)
	MarkGroupRead(ctx context.Context, req groupmessaging.MarkReadRequest) (groupmessaging.MarkReadResponse, error)
	EditGroupMessage(ctx context.Context, req groupmessaging.EditRequest) (groupmessaging.EditResponse, error)
	RegisterGroupDevice(ctx context.Context, req groupmessaging.RegisterDeviceRequest) (groupmessaging.RosterFence, error)
	GetGroupDevices(ctx context.Context, groupID, userID string) (groupmessaging.GetGroupDevicesResult, error)
	GetGroupUnread(ctx context.Context, req groupmessaging.UnreadRequest) (groupmessaging.UnreadResponse, error)
	ListGroupMessages(ctx context.Context, req groupmessaging.ListRequest) (groupmessaging.ListResponse, error)
	AckGroupMessageDelivered(ctx context.Context, req groupmessaging.AckDeliveredRequest) (groupmessaging.AckDeliveredResponse, error)
	AckGroupMessageRead(ctx context.Context, req groupmessaging.AckReadRequest) (groupmessaging.AckReadResponse, error)
	GetGroupMessageReceipts(ctx context.Context, req groupmessaging.ReceiptsRequest) (groupmessaging.ReceiptsResponse, error)
}
