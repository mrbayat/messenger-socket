package port

import (
	"context"

	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
)

// MediaClient is the application-side abstraction over the media
// gRPC service. Thirteen methods covering room lifecycle, WebRTC
// transport setup (including ICE restart), producer/consumer
// management (including preferred layers), and COTURN ICE configuration.
//
// NAMESPACING NOTE: unlike UserPresenceClient / UserAccountClient —
// which use lightweight domain-typed
// request/response structs and translate at the adapter — this
// port deliberately exposes the generated protobuf types
// (mediapb.*) directly. Reasons:
//
//   - Media payloads include opaque JSON blobs for RTP capabilities,
//     ICE candidates, DTLS parameters, COTURN credentials, and
//     app-data. Wrapping 13 request/response pairs (26 types) with
//     domain shells that just shuttle strings through would be
//     redundant for a zero-caller infrastructure deliverable.
//   - Future media features that need a domain layer (e.g., a
//     typed CoturnConfig with parsed ICE/TURN credentials) can
//     introduce wrappers at the feature boundary, not here. Each
//     future consumer makes its own decision about domain
//     abstraction.
//   - The "no callers yet" boundary in this phase means there is
//     no downstream code being coupled to mediapb today; the cost
//     of the protobuf-in-port is bounded by the future consumers
//     that import this interface.
//
// All methods are context-aware: the caller's deadline /
// cancellation propagates. The infrastructure adapter also applies
// a per-service default timeout from config so callers without
// their own deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError in
// the adapter so the application layer never sees
// google.golang.org/grpc/* types.
type MediaClient interface {
	// Room lifecycle.
	CreateRoom(ctx context.Context, req *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error)
	LeaveRoom(ctx context.Context, req *mediapb.LeaveRoomRequest) (*mediapb.LeaveRoomResponse, error)
	EndRoom(ctx context.Context, req *mediapb.EndRoomRequest) (*mediapb.EndRoomResponse, error)

	// WebRTC transport.
	CreateWebRtcTransport(ctx context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error)
	ConnectWebRtcTransport(ctx context.Context, req *mediapb.ConnectWebRtcTransportRequest) (*mediapb.ConnectWebRtcTransportResponse, error)
	RestartIce(ctx context.Context, req *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error)

	// Producer / consumer.
	Produce(ctx context.Context, req *mediapb.ProduceRequest) (*mediapb.ProduceResponse, error)
	Consume(ctx context.Context, req *mediapb.ConsumeRequest) (*mediapb.ConsumeResponse, error)
	SetConsumerPreferredLayers(ctx context.Context, req *mediapb.SetConsumerPreferredLayersRequest) (*mediapb.SetConsumerPreferredLayersResponse, error)
	GetProducers(ctx context.Context, req *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error)
	MuteProducer(ctx context.Context, req *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error)
	UnmuteProducer(ctx context.Context, req *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error)

	// ICE / TURN.
	CoturnConfig(ctx context.Context, req *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error)
}
