// Package useraccount is the infrastructure-side adapter for the
// user-account gRPC service. It wraps the generated stub, translates
// between protobuf and domain types (Adapter pattern), and applies a
// default per-call timeout from config so callers without their own
// deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types.
package useraccount

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/user_account/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.UserAccountClient on top of the generated stub.
type Client struct {
	stub    pb.UserAccountServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each one
// needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.UserAccount)
	if err != nil {
		return nil, fmt.Errorf("user-account client: %w", err)
	}
	return &Client{
		stub:    pb.NewUserAccountServiceClient(conn),
		timeout: cfg.UserAccount,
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

// GetUserPrivacySettings implements port.UserAccountClient.
func (c *Client) GetUserPrivacySettings(ctx context.Context, userID string) (account.UserPrivacySettings, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.GetUserPrivacySettings(ctx, &pb.GetUserPrivacySettingsRequest{
		UserId: userID,
	})
	if err != nil {
		return account.UserPrivacySettings{}, grpcinfra.MapError(err)
	}
	return mapPrivacySettings(resp), nil
}

// GetUsersPrivacySettings implements port.UserAccountClient via the
// upstream GetUsersPrivacySettings batch RPC. Results are keyed by
// userID from each settings entry.
func (c *Client) GetUsersPrivacySettings(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error) {
	if len(userIDs) == 0 {
		return make(map[string]account.UserPrivacySettings), nil
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetUsersPrivacySettings(ctx, &pb.GetUsersPrivacySettingsRequest{
		UserIds: userIDs,
	})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	out := make(map[string]account.UserPrivacySettings, len(resp.GetSettings()))
	for i, item := range resp.GetSettings() {
		mapped := mapPrivacySettings(item)
		key := mapped.UserID
		// Fall back to request order if upstream omitted userId on an entry.
		if key == "" && i < len(userIDs) {
			key = userIDs[i]
			mapped.UserID = key
		}
		if key == "" {
			continue
		}
		out[key] = mapped
	}
	return out, nil
}

// GetUserNotificationSettings implements port.UserAccountClient.
func (c *Client) GetUserNotificationSettings(ctx context.Context, userID string) (account.UserNotificationSettings, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.GetUserNotificationSettings(ctx, &pb.GetUserNotificationSettingsRequest{
		UserId: userID,
	})
	if err != nil {
		return account.UserNotificationSettings{}, grpcinfra.MapError(err)
	}
	return account.UserNotificationSettings{
		UserID:                   resp.GetUserId(),
		PushNotificationsEnabled: resp.GetPushNotificationsEnabled(),
		SoundEnabled:             resp.GetSoundEnabled(),
		VibrationEnabled:         resp.GetVibrationEnabled(),
		ShowPreview:              resp.GetShowPreview(),
		MuteAllChats:             resp.GetMuteAllChats(),
		MuteGroupChats:           resp.GetMuteGroupChats(),
		MutePrivateChats:         resp.GetMutePrivateChats(),
		DoNotDisturbMode:         resp.GetDoNotDisturbMode(),
	}, nil
}

func mapPrivacySettings(resp *pb.GetUserPrivacySettingsResponse) account.UserPrivacySettings {
	if resp == nil {
		return account.UserPrivacySettings{}
	}
	return account.UserPrivacySettings{
		UserID:                        resp.GetUserId(),
		LastSeenVisibility:            account.Visibility(resp.GetLastSeenVisibility()),
		ProfilePhotoVisibility:        account.Visibility(resp.GetProfilePhotoVisibility()),
		StatusVisibility:              account.Visibility(resp.GetStatusVisibility()),
		ReadReceiptsEnabled:           resp.GetReadReceiptsEnabled(),
		CallsVisibility:               account.Visibility(resp.GetCallsVisibility()),
		GroupsVisibility:              account.Visibility(resp.GetGroupsVisibility()),
		TwoStepVerificationPINEnabled: resp.GetTwoStepVerificationPinEnabled(),
	}
}
