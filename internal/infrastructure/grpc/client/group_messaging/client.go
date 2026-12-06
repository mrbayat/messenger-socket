// Package groupmessagingclient is the infrastructure-side adapter for
// group-messaging-service's GroupMessaging RPCs. It wraps the generated
// stub, translates between protobuf and domain types (Adapter pattern),
// and applies a default per-call timeout from config so callers without
// their own deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types — except
// roster fence mismatch, which is decoded from FailedPrecondition
// details into *groupmessaging.FenceMismatchError before MapError.
//
// Metadata (x-api-key) is attached automatically by the unary
// client interceptor installed by manager.dial — see
// internal/infrastructure/grpc/interceptor/metadata.go. The API
// key value is NEVER logged anywhere; it flows through
// metadata.AppendToOutgoingContext at the transport layer only.
//
// Structural sibling of internal/infrastructure/grpc/client/
// user_device_cache — same shape, different proto.
package groupmessagingclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.GroupMessagingClient on top of the generated stub.
type Client struct {
	stub    pb.GroupMessagingClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each one
// needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.GroupMessaging)
	if err != nil {
		return nil, fmt.Errorf("group-messaging client: %w", err)
	}
	return &Client{
		stub:    pb.NewGroupMessagingClient(conn),
		timeout: cfg.GroupMessaging,
	}, nil
}

// withTimeout returns a derived context bounded by the configured
// timeout if the caller's context has no deadline. When the caller
// already supplied a deadline we honour it unchanged.
func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout.Timeout)
}

// SendGroupMessage implements port.GroupMessagingClient.
func (c *Client) SendGroupMessage(ctx context.Context, req groupmessaging.SendRequest) (groupmessaging.SendResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.SendResponse{}, errors.New("SendGroupMessage: GroupID is required")
	}
	if req.ClientMessageID == "" {
		return groupmessaging.SendResponse{}, errors.New("SendGroupMessage: ClientMessageID is required")
	}
	if req.SenderUserID == "" {
		return groupmessaging.SendResponse{}, errors.New("SendGroupMessage: SenderUserID is required")
	}
	if req.SenderDeviceID == "" {
		return groupmessaging.SendResponse{}, errors.New("SendGroupMessage: SenderDeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.SendGroupMessage(ctx, &pb.SendGroupMessageRequest{
		GroupId:                   req.GroupID,
		ClientMessageId:           req.ClientMessageID,
		Epoch:                     req.Epoch,
		ParticipantMobileRevision: req.ParticipantMobileRevision,
		ParticipantWebRevision:    req.ParticipantWebRevision,
		Ciphertext:                copyBytes(req.Ciphertext),
		MessageType:               req.MessageType,
		Distributions:             toProtoEnvelopes(req.Distributions),
		SenderUserId:              req.SenderUserID,
		SenderDeviceId:            req.SenderDeviceID,
	})
	if err != nil {
		return groupmessaging.SendResponse{}, mapRPCError(err)
	}
	return groupmessaging.SendResponse{
		MessageID: resp.GetMessageId(),
		SentAtMs:  resp.GetSentAtMs(),
		Epoch:     resp.GetEpoch(),
		UserIDs:   copyStrings(resp.GetUserIds()),
	}, nil
}

// GetSenderKeys implements port.GroupMessagingClient.
func (c *Client) GetSenderKeys(ctx context.Context, req groupmessaging.GetSenderKeysRequest) (groupmessaging.GetSenderKeysResponse, error) {
	if req.RecipientUserID == "" {
		return groupmessaging.GetSenderKeysResponse{}, errors.New("GetSenderKeys: RecipientUserID is required")
	}
	if req.RecipientDeviceID == "" {
		return groupmessaging.GetSenderKeysResponse{}, errors.New("GetSenderKeys: RecipientDeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	queries := make([]*pb.SenderKeyQuery, 0, len(req.Queries))
	for _, q := range req.Queries {
		queries = append(queries, &pb.SenderKeyQuery{
			GroupId:        q.GroupID,
			SenderDeviceId: q.SenderDeviceID,
			Epoch:          q.Epoch,
		})
	}

	resp, err := c.stub.GetSenderKeys(ctx, &pb.GetSenderKeysRequest{
		RecipientUserId:   req.RecipientUserID,
		RecipientDeviceId: req.RecipientDeviceID,
		Queries:           queries,
	})
	if err != nil {
		return groupmessaging.GetSenderKeysResponse{}, mapRPCError(err)
	}

	src := resp.GetKeys()
	keys := make([]groupmessaging.SenderKeyRecord, 0, len(src))
	for _, k := range src {
		if k == nil {
			continue
		}
		keys = append(keys, groupmessaging.SenderKeyRecord{
			GroupID:        k.GetGroupId(),
			SenderDeviceID: k.GetSenderDeviceId(),
			Epoch:          k.GetEpoch(),
			SenderUserID:   k.GetSenderUserId(),
			SKDM:           copyBytes(k.GetSkdm()),
		})
	}
	return groupmessaging.GetSenderKeysResponse{Keys: keys}, nil
}

// GetGroupFence implements port.GroupMessagingClient.
// Membership-gated fence read. Read-only: device must already be
// registered in group_devices; this RPC never writes group_devices.
func (c *Client) GetGroupFence(ctx context.Context, groupID, userID, deviceID string) (groupmessaging.RosterFence, error) {
	if groupID == "" {
		return groupmessaging.RosterFence{}, errors.New("GetGroupFence: groupID is required")
	}
	if userID == "" {
		return groupmessaging.RosterFence{}, errors.New("GetGroupFence: userID is required")
	}
	if deviceID == "" {
		return groupmessaging.RosterFence{}, errors.New("GetGroupFence: deviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupFence(ctx, &pb.GetGroupFenceRequest{
		GroupId:  groupID,
		UserId:   userID,
		DeviceId: deviceID,
	})
	if err != nil {
		return groupmessaging.RosterFence{}, mapRPCError(err)
	}
	return mapFence(resp), nil
}

// PutSenderKeys implements port.GroupMessagingClient.
func (c *Client) PutSenderKeys(ctx context.Context, req groupmessaging.PutSenderKeysRequest) (groupmessaging.PutSenderKeysResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.PutSenderKeysResponse{}, errors.New("PutSenderKeys: GroupID is required")
	}
	if req.SenderUserID == "" {
		return groupmessaging.PutSenderKeysResponse{}, errors.New("PutSenderKeys: SenderUserID is required")
	}
	if req.SenderDeviceID == "" {
		return groupmessaging.PutSenderKeysResponse{}, errors.New("PutSenderKeys: SenderDeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.PutSenderKeys(ctx, &pb.PutSenderKeysRequest{
		GroupId:                   req.GroupID,
		Epoch:                     req.Epoch,
		ParticipantMobileRevision: req.ParticipantMobileRevision,
		ParticipantWebRevision:    req.ParticipantWebRevision,
		Distributions:             toProtoEnvelopes(req.Distributions),
		SenderUserId:              req.SenderUserID,
		SenderDeviceId:            req.SenderDeviceID,
	})
	if err != nil {
		return groupmessaging.PutSenderKeysResponse{}, mapRPCError(err)
	}
	return groupmessaging.PutSenderKeysResponse{
		Epoch:   resp.GetEpoch(),
		Written: resp.GetWritten(),
	}, nil
}

// DeleteGroupMessage implements port.GroupMessagingClient.
func (c *Client) DeleteGroupMessage(ctx context.Context, req groupmessaging.DeleteRequest) (groupmessaging.DeleteResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.DeleteResponse{}, errors.New("DeleteGroupMessage: GroupID is required")
	}
	if len(req.TargetMessageIDs) == 0 {
		return groupmessaging.DeleteResponse{}, errors.New("DeleteGroupMessage: TargetMessageIDs is required")
	}
	if req.SenderUserID == "" {
		return groupmessaging.DeleteResponse{}, errors.New("DeleteGroupMessage: SenderUserID is required")
	}
	if req.SenderDeviceID == "" {
		return groupmessaging.DeleteResponse{}, errors.New("DeleteGroupMessage: SenderDeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.DeleteGroupMessage(ctx, &pb.DeleteGroupMessageRequest{
		GroupId:          req.GroupID,
		TargetMessageIds: copyStrings(req.TargetMessageIDs),
		SenderUserId:     req.SenderUserID,
		SenderDeviceId:   req.SenderDeviceID,
	})
	if err != nil {
		return groupmessaging.DeleteResponse{}, mapRPCError(err)
	}

	src := resp.GetItems()
	items := make([]groupmessaging.DeleteItem, 0, len(src))
	for _, it := range src {
		if it == nil {
			continue
		}
		items = append(items, groupmessaging.DeleteItem{
			TargetMessageID: it.GetTargetMessageId(),
			MessageID:       it.GetMessageId(),
			SentAtMs:        it.GetSentAtMs(),
			Epoch:           it.GetEpoch(),
			Error:           it.GetError(),
		})
	}
	return groupmessaging.DeleteResponse{
		Items:   items,
		UserIDs: copyStrings(resp.GetUserIds()),
	}, nil
}

// HideGroupMessages implements port.GroupMessagingClient (delete-for-me).
func (c *Client) HideGroupMessages(ctx context.Context, req groupmessaging.HideRequest) (groupmessaging.HideResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.HideResponse{}, errors.New("HideGroupMessages: GroupID is required")
	}
	if len(req.TargetMessageIDs) == 0 {
		return groupmessaging.HideResponse{}, errors.New("HideGroupMessages: TargetMessageIDs is required")
	}
	if req.UserID == "" {
		return groupmessaging.HideResponse{}, errors.New("HideGroupMessages: UserID is required")
	}
	if req.DeviceID == "" {
		return groupmessaging.HideResponse{}, errors.New("HideGroupMessages: DeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.HideGroupMessages(ctx, &pb.HideGroupMessagesRequest{
		GroupId:          req.GroupID,
		TargetMessageIds: copyStrings(req.TargetMessageIDs),
		UserId:           req.UserID,
		DeviceId:         req.DeviceID,
	})
	if err != nil {
		return groupmessaging.HideResponse{}, mapRPCError(err)
	}
	return groupmessaging.HideResponse{TargetMessageIDs: copyStrings(resp.GetTargetMessageIds())}, nil
}

// ClearGroupMessages implements port.GroupMessagingClient (clear chat for me).
func (c *Client) ClearGroupMessages(ctx context.Context, req groupmessaging.ClearRequest) (groupmessaging.ClearResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.ClearResponse{}, errors.New("ClearGroupMessages: GroupID is required")
	}
	if req.UserID == "" {
		return groupmessaging.ClearResponse{}, errors.New("ClearGroupMessages: UserID is required")
	}
	if req.DeviceID == "" {
		return groupmessaging.ClearResponse{}, errors.New("ClearGroupMessages: DeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.ClearGroupMessages(ctx, &pb.ClearGroupMessagesRequest{
		GroupId:  req.GroupID,
		UserId:   req.UserID,
		DeviceId: req.DeviceID,
	})
	if err != nil {
		return groupmessaging.ClearResponse{}, mapRPCError(err)
	}
	return groupmessaging.ClearResponse{
		ClearedBefore: resp.GetClearedBefore(),
		ClearedAtMs:   resp.GetClearedAtMs(),
	}, nil
}

// EditGroupMessage implements port.GroupMessagingClient.
func (c *Client) EditGroupMessage(ctx context.Context, req groupmessaging.EditRequest) (groupmessaging.EditResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.EditResponse{}, errors.New("EditGroupMessage: GroupID is required")
	}
	if req.TargetMessageID == "" {
		return groupmessaging.EditResponse{}, errors.New("EditGroupMessage: TargetMessageID is required")
	}
	if req.ClientMessageID == "" {
		return groupmessaging.EditResponse{}, errors.New("EditGroupMessage: ClientMessageID is required")
	}
	if req.SenderUserID == "" {
		return groupmessaging.EditResponse{}, errors.New("EditGroupMessage: SenderUserID is required")
	}
	if req.SenderDeviceID == "" {
		return groupmessaging.EditResponse{}, errors.New("EditGroupMessage: SenderDeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.EditGroupMessage(ctx, &pb.EditGroupMessageRequest{
		GroupId:                   req.GroupID,
		TargetMessageId:           req.TargetMessageID,
		ClientMessageId:           req.ClientMessageID,
		Epoch:                     req.Epoch,
		ParticipantMobileRevision: req.ParticipantMobileRevision,
		ParticipantWebRevision:    req.ParticipantWebRevision,
		Ciphertext:                copyBytes(req.Ciphertext),
		Distributions:             toProtoEnvelopes(req.Distributions),
		SenderUserId:              req.SenderUserID,
		SenderDeviceId:            req.SenderDeviceID,
	})
	if err != nil {
		return groupmessaging.EditResponse{}, mapRPCError(err)
	}
	return groupmessaging.EditResponse{
		MessageID:       resp.GetMessageId(),
		SentAtMs:        resp.GetSentAtMs(),
		Epoch:           resp.GetEpoch(),
		TargetMessageID: resp.GetTargetMessageId(),
		UserIDs:         copyStrings(resp.GetUserIds()),
	}, nil
}

// GetGroupDevices implements port.GroupMessagingClient.
// Membership-gated list; Devices is never nil.
func (c *Client) GetGroupDevices(ctx context.Context, groupID, userID, deviceID string) (groupmessaging.GetGroupDevicesResult, error) {
	if groupID == "" {
		return groupmessaging.GetGroupDevicesResult{}, errors.New("GetGroupDevices: groupID is required")
	}
	if userID == "" {
		return groupmessaging.GetGroupDevicesResult{}, errors.New("GetGroupDevices: userID is required")
	}
	if deviceID == "" {
		return groupmessaging.GetGroupDevicesResult{}, errors.New("GetGroupDevices: deviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupDevices(ctx, &pb.GetGroupDevicesRequest{
		GroupId:  groupID,
		UserId:   userID,
		DeviceId: deviceID,
	})
	if err != nil {
		return groupmessaging.GetGroupDevicesResult{}, mapRPCError(err)
	}

	src := resp.GetDevices()
	devices := make([]groupmessaging.GroupDevice, 0, len(src))
	for _, d := range src {
		if d == nil {
			continue
		}
		devices = append(devices, groupmessaging.GroupDevice{
			UserID:   d.GetUserId(),
			DeviceID: d.GetDeviceId(),
		})
	}
	return groupmessaging.GetGroupDevicesResult{
		Devices:                       devices,
		CurrentParticipantWebRevision: resp.GetCurrentParticipantWebRevision(),
	}, nil
}

// AckGroupMessageDelivered implements port.GroupMessagingClient.
// Per-message receipt upsert for the recipient. Items is never nil.
func (c *Client) AckGroupMessageDelivered(ctx context.Context, req groupmessaging.AckDeliveredRequest) (groupmessaging.AckDeliveredResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.AckDeliveredResponse{}, errors.New("AckGroupMessageDelivered: GroupID is required")
	}
	if len(req.MessageIDs) == 0 {
		return groupmessaging.AckDeliveredResponse{}, errors.New("AckGroupMessageDelivered: MessageIDs is required")
	}
	if req.UserID == "" {
		return groupmessaging.AckDeliveredResponse{}, errors.New("AckGroupMessageDelivered: UserID is required")
	}
	if req.DeviceID == "" {
		return groupmessaging.AckDeliveredResponse{}, errors.New("AckGroupMessageDelivered: DeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.AckGroupMessageDelivered(ctx, &pb.AckGroupMessageDeliveredRequest{
		GroupId:    req.GroupID,
		MessageIds: copyStrings(req.MessageIDs),
		UserId:     req.UserID,
		DeviceId:   req.DeviceID,
	})
	if err != nil {
		return groupmessaging.AckDeliveredResponse{}, mapRPCError(err)
	}

	src := resp.GetItems()
	items := make([]groupmessaging.AckDeliveredItem, 0, len(src))
	for _, it := range src {
		if it == nil {
			continue
		}
		items = append(items, groupmessaging.AckDeliveredItem{
			MessageID:              it.GetMessageId(),
			Applied:                it.GetApplied(),
			DeliveredCount:         it.GetDeliveredCount(),
			ExpectedRecipientCount: it.GetExpectedRecipientCount(),
			Error:                  it.GetError(),
		})
	}
	return groupmessaging.AckDeliveredResponse{Items: items}, nil
}

// AckGroupMessageRead implements port.GroupMessagingClient.
// Per-message receipt upsert for the reader. Items is never nil.
func (c *Client) AckGroupMessageRead(ctx context.Context, req groupmessaging.AckReadRequest) (groupmessaging.AckReadResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.AckReadResponse{}, errors.New("AckGroupMessageRead: GroupID is required")
	}
	if len(req.MessageIDs) == 0 {
		return groupmessaging.AckReadResponse{}, errors.New("AckGroupMessageRead: MessageIDs is required")
	}
	if req.UserID == "" {
		return groupmessaging.AckReadResponse{}, errors.New("AckGroupMessageRead: UserID is required")
	}
	if req.DeviceID == "" {
		return groupmessaging.AckReadResponse{}, errors.New("AckGroupMessageRead: DeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.AckGroupMessageRead(ctx, &pb.AckGroupMessageReadRequest{
		GroupId:    req.GroupID,
		MessageIds: copyStrings(req.MessageIDs),
		UserId:     req.UserID,
		DeviceId:   req.DeviceID,
	})
	if err != nil {
		return groupmessaging.AckReadResponse{}, mapRPCError(err)
	}

	src := resp.GetItems()
	items := make([]groupmessaging.AckReadItem, 0, len(src))
	for _, it := range src {
		if it == nil {
			continue
		}
		items = append(items, groupmessaging.AckReadItem{
			MessageID:              it.GetMessageId(),
			Applied:                it.GetApplied(),
			DeliveredCount:         it.GetDeliveredCount(),
			ReadCount:              it.GetReadCount(),
			ExpectedRecipientCount: it.GetExpectedRecipientCount(),
			Error:                  it.GetError(),
		})
	}
	return groupmessaging.AckReadResponse{Items: items}, nil
}

// GetGroupMessageReceipts implements port.GroupMessagingClient.
// Sender-only read; Receipts is never nil.
func (c *Client) GetGroupMessageReceipts(ctx context.Context, req groupmessaging.ReceiptsRequest) (groupmessaging.ReceiptsResponse, error) {
	if req.GroupID == "" {
		return groupmessaging.ReceiptsResponse{}, errors.New("GetGroupMessageReceipts: GroupID is required")
	}
	if req.MessageID == "" {
		return groupmessaging.ReceiptsResponse{}, errors.New("GetGroupMessageReceipts: MessageID is required")
	}
	if req.UserID == "" {
		return groupmessaging.ReceiptsResponse{}, errors.New("GetGroupMessageReceipts: UserID is required")
	}
	if req.DeviceID == "" {
		return groupmessaging.ReceiptsResponse{}, errors.New("GetGroupMessageReceipts: DeviceID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupMessageReceipts(ctx, &pb.GetGroupMessageReceiptsRequest{
		GroupId:   req.GroupID,
		MessageId: req.MessageID,
		UserId:    req.UserID,
		DeviceId:  req.DeviceID,
	})
	if err != nil {
		return groupmessaging.ReceiptsResponse{}, mapRPCError(err)
	}

	src := resp.GetReceipts()
	receipts := make([]groupmessaging.ReceiptEntry, 0, len(src))
	for _, r := range src {
		if r == nil {
			continue
		}
		receipts = append(receipts, groupmessaging.ReceiptEntry{
			UserID:        r.GetUserId(),
			DeliveredAtMs: r.GetDeliveredAtMs(),
			ReadAtMs:      r.GetReadAtMs(),
		})
	}
	return groupmessaging.ReceiptsResponse{
		MessageID: resp.GetMessageId(),
		Receipts:  receipts,
	}, nil
}

// SyncSenderReceiptStatuses implements port.GroupMessagingClient.
func (c *Client) SyncSenderReceiptStatuses(ctx context.Context, req groupmessaging.SyncSenderReceiptsRequest) (groupmessaging.SyncSenderReceiptsResponse, error) {
	if req.UserID == "" {
		return groupmessaging.SyncSenderReceiptsResponse{}, errors.New("SyncSenderReceiptStatuses: UserID is required")
	}
	if len(req.Groups) == 0 {
		return groupmessaging.SyncSenderReceiptsResponse{}, errors.New("SyncSenderReceiptStatuses: Groups is required")
	}

	groups := make([]*pb.GroupReceiptSyncCursor, 0, len(req.Groups))
	for _, g := range req.Groups {
		groups = append(groups, &pb.GroupReceiptSyncCursor{
			GroupId:        g.GroupID,
			UpdatedAfterMs: g.UpdatedAfterMs,
		})
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.SyncSenderReceiptStatuses(ctx, &pb.SyncSenderReceiptStatusesRequest{
		UserId: req.UserID,
		Groups: groups,
	})
	if err != nil {
		return groupmessaging.SyncSenderReceiptsResponse{}, mapRPCError(err)
	}

	items := make([]groupmessaging.SenderReceiptStatusItem, 0, len(resp.GetItems()))
	for _, it := range resp.GetItems() {
		if it == nil {
			continue
		}
		items = append(items, groupmessaging.SenderReceiptStatusItem{
			GroupID:                it.GetGroupId(),
			MessageID:              it.GetMessageId(),
			Status:                 it.GetStatus(),
			ExpectedRecipientCount: it.GetExpectedRecipientCount(),
			UpdatedAtMs:            it.GetUpdatedAtMs(),
		})
	}
	cursors := make([]groupmessaging.ReceiptSyncCursor, 0, len(resp.GetNextCursors()))
	for _, c := range resp.GetNextCursors() {
		if c == nil {
			continue
		}
		cursors = append(cursors, groupmessaging.ReceiptSyncCursor{
			GroupID:        c.GetGroupId(),
			UpdatedAfterMs: c.GetUpdatedAfterMs(),
		})
	}
	return groupmessaging.SyncSenderReceiptsResponse{
		Items:       items,
		NextCursors: cursors,
		HasMore:     resp.GetHasMore(),
	}, nil
}

// SyncGroups implements port.GroupMessagingClient over GMS server streaming.
// Deliberately does NOT apply c.withTimeout (the unary 10s default): the caller
// provides a dedicated stream timeout (group_messaging.sync_stream_timeout).
func (c *Client) SyncGroups(
	ctx context.Context,
	req groupmessaging.SyncRequest,
	onBatch func(groupmessaging.SyncBatch) error,
	onStatus func(groupmessaging.SyncGroupStatus) error,
	onStarted func(groupmessaging.SyncStarted) error,
	onSenderKeys func(groupmessaging.SyncSenderKeys) error,
) error {
	if req.UserID == "" {
		return errors.New("SyncGroups: UserID is required")
	}
	if req.DeviceID == "" {
		return errors.New("SyncGroups: DeviceID is required")
	}
	if len(req.Groups) == 0 {
		return errors.New("SyncGroups: Groups is required")
	}

	groups := make([]*pb.GroupSyncCursor, 0, len(req.Groups))
	for _, g := range req.Groups {
		groups = append(groups, &pb.GroupSyncCursor{
			GroupId:        g.GroupID,
			LastMessageId:  g.LastMessageID,
			HistoryVersion: g.HistoryVersion,
			Epoch:          g.Epoch,
		})
	}

	stream, err := c.stub.SyncGroups(ctx, &pb.SyncGroupsRequest{
		UserId:   req.UserID,
		DeviceId: req.DeviceID,
		Groups:   groups,
	})
	if err != nil {
		return mapStreamError(ctx, err)
	}

	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return mapStreamError(ctx, err)
		}

		switch payload := resp.GetPayload().(type) {
		case *pb.SyncGroupsResponse_Batch:
			if payload.Batch == nil || onBatch == nil {
				continue
			}
			src := payload.Batch.GetItems()
			items := make([]groupmessaging.SyncMessageItem, 0, len(src))
			for _, it := range src {
				if it == nil {
					continue
				}
				items = append(items, groupmessaging.SyncMessageItem{
					MessageID:       it.GetMessageId(),
					SentAtMs:        it.GetSentAtMs(),
					MessageType:     it.GetMessageType(),
					SenderUserID:    it.GetSenderUserId(),
					SenderDeviceID:  it.GetSenderDeviceId(),
					Epoch:           it.GetEpoch(),
					Ciphertext:      copyBytes(it.GetCiphertext()),
					TargetMessageID: it.GetTargetMessageId(),
				})
			}
			if err := onBatch(groupmessaging.SyncBatch{
				GroupID:    payload.Batch.GetGroupId(),
				Items:      items,
				NextCursor: payload.Batch.GetNextCursor(),
			}); err != nil {
				return err
			}
		case *pb.SyncGroupsResponse_GroupStatus:
			if payload.GroupStatus == nil || onStatus == nil {
				continue
			}
			if err := onStatus(groupmessaging.SyncGroupStatus{
				GroupID:        payload.GroupStatus.GetGroupId(),
				Status:         payload.GroupStatus.GetStatus(),
				HasMore:        payload.GroupStatus.GetHasMore(),
				NextCursor:     payload.GroupStatus.GetNextCursor(),
				ResyncRequired: payload.GroupStatus.GetResyncRequired(),
				HistoryVersion: payload.GroupStatus.GetHistoryVersion(),
			}); err != nil {
				return err
			}
		case *pb.SyncGroupsResponse_Started:
			if payload.Started == nil || onStarted == nil {
				continue
			}
			if err := onStarted(groupmessaging.SyncStarted{
				GroupID:        payload.Started.GetGroupId(),
				HistoryVersion: payload.Started.GetHistoryVersion(),
				ResyncRequired: payload.Started.GetResyncRequired(),
				StartCursor:    payload.Started.GetStartCursor(),
			}); err != nil {
				return err
			}
		case *pb.SyncGroupsResponse_SenderKeys:
			if payload.SenderKeys == nil || onSenderKeys == nil {
				continue
			}
			src := payload.SenderKeys.GetKeys()
			keys := make([]groupmessaging.SenderKeyRecord, 0, len(src))
			for _, k := range src {
				if k == nil {
					continue
				}
				keys = append(keys, groupmessaging.SenderKeyRecord{
					GroupID:        k.GetGroupId(),
					SenderDeviceID: k.GetSenderDeviceId(),
					Epoch:          k.GetEpoch(),
					SenderUserID:   k.GetSenderUserId(),
					SKDM:           copyBytes(k.GetSkdm()),
				})
			}
			if err := onSenderKeys(groupmessaging.SyncSenderKeys{
				GroupID: payload.SenderKeys.GetGroupId(),
				Keys:    keys,
			}); err != nil {
				return err
			}
		}
	}
}

// mapStreamError returns context.Canceled ONLY when the caller's own
// context was canceled (e.g. socket disconnect). If ctx.Err() == nil
// and GMS closed the stream with codes.Canceled (server restart /
// shutdown), it falls through to mapRPCError so the connected client
// receives group:sync:error (INTERNAL_ERROR) instead of hanging.
func mapStreamError(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	return mapRPCError(err)
}

// mapRPCError decodes a RosterFence FailedPrecondition detail into
// FenceMismatchError and distinguishes group-not-found from
// message-not-found on codes.NotFound; otherwise delegates to MapError.
func mapRPCError(err error) error {
	if fence, ok := extractFenceMismatch(err); ok {
		return &groupmessaging.FenceMismatchError{Fence: fence}
	}
	if isGroupNotFoundStatus(err) {
		return fmt.Errorf("%w: %w", groupmessaging.ErrGroupNotFound, grpcinfra.MapError(err))
	}
	return grpcinfra.MapError(err)
}

func isGroupNotFoundStatus(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.NotFound {
		return false
	}
	msg := strings.ToUpper(st.Message())
	return strings.Contains(msg, "GROUP_NOT_FOUND") ||
		strings.Contains(msg, "GROUP NOT FOUND") ||
		strings.Contains(msg, "NOT_GROUP_MEMBER") ||
		strings.Contains(msg, "NOT A GROUP MEMBER") ||
		strings.Contains(msg, "NOT_ACTIVE_MEMBER")
}

func extractFenceMismatch(err error) (groupmessaging.RosterFence, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return groupmessaging.RosterFence{}, false
	}
	for _, d := range st.Details() {
		switch v := d.(type) {
		case *pb.RosterFence:
			return mapFence(v), true
		case *anypb.Any:
			msg, unpackErr := v.UnmarshalNew()
			if unpackErr != nil {
				continue
			}
			if fence, ok := msg.(*pb.RosterFence); ok {
				return mapFence(fence), true
			}
		}
	}
	return groupmessaging.RosterFence{}, false
}

func mapFence(f *pb.RosterFence) groupmessaging.RosterFence {
	if f == nil {
		return groupmessaging.RosterFence{UserIDs: []string{}}
	}
	return groupmessaging.RosterFence{
		CurrentEpoch:                     f.GetCurrentEpoch(),
		CurrentParticipantMobileRevision: f.GetCurrentParticipantMobileRevision(),
		UserIDs:                          copyStrings(f.GetUserIds()),
		CurrentParticipantWebRevision:    f.GetCurrentParticipantWebRevision(),
	}
}

func toProtoEnvelopes(in []groupmessaging.DeviceEnvelope) []*pb.DeviceEnvelope {
	out := make([]*pb.DeviceEnvelope, 0, len(in))
	for _, e := range in {
		out = append(out, &pb.DeviceEnvelope{
			RecipientUserId:   e.RecipientUserID,
			RecipientDeviceId: e.RecipientDeviceID,
			Skdm:              copyBytes(e.SKDM),
		})
	}
	return out
}

func copyBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	out := make([]byte, len(src))
	copy(out, src)
	return out
}

func copyStrings(src []string) []string {
	if src == nil {
		return []string{}
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

var _ port.GroupMessagingClient = (*Client)(nil)
