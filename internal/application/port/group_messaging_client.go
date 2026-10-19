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
// CURRENT CONSUMERS: none. This port is wired through DI so a
// future group-chat feature handler can inject it; today no
// application service or handler calls any method. The infrastructure
// is in place; consumers come in a later phase.
type GroupMessagingClient interface {
	SendGroupMessage(ctx context.Context, req groupmessaging.SendRequest) (groupmessaging.SendResponse, error)
	GetSenderKeys(ctx context.Context, req groupmessaging.GetSenderKeysRequest) (groupmessaging.GetSenderKeysResponse, error)
	GetGroupFence(ctx context.Context, groupID string) (groupmessaging.RosterFence, error)
	PutSenderKeys(ctx context.Context, req groupmessaging.PutSenderKeysRequest) (groupmessaging.PutSenderKeysResponse, error)
	DeleteGroupMessage(ctx context.Context, req groupmessaging.DeleteRequest) (groupmessaging.DeleteResponse, error)
	EditGroupMessage(ctx context.Context, req groupmessaging.EditRequest) (groupmessaging.EditResponse, error)
}
