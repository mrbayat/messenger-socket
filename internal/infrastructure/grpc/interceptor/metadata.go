// Package interceptor hosts the gateway's gRPC client-side
// interceptors. They are dial-option-installed by the connection
// manager, so every RPC issued through a managed connection picks them
// up automatically.
package interceptor

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// PairsFunc is a hook the metadata interceptor calls per RPC to obtain
// extra header pairs (request id, trace id, tenant id, etc.). Returning
// nil leaves only the static headers in place. Pluggable so future
// phases can wire request-scoped values without rebuilding interceptors.
type PairsFunc func(ctx context.Context, method string) []string

// Metadata returns a UnaryClientInterceptor that injects a fixed pair
// list (typically the per-service x-api-key) into every outbound
// request, along with anything extras yields. The fixed pairs are
// supplied as alternating key/value strings — empty strings are
// dropped so an unset API key does not produce an empty header.
func Metadata(fixed []string, extras PairsFunc) grpc.UnaryClientInterceptor {
	cleaned := dropEmptyPairs(fixed)
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		pairs := cleaned
		if extras != nil {
			extra := dropEmptyPairs(extras(ctx, method))
			if len(extra) > 0 {
				combined := make([]string, 0, len(cleaned)+len(extra))
				combined = append(combined, cleaned...)
				combined = append(combined, extra...)
				pairs = combined
			}
		}
		if len(pairs) > 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// APIKey is the convenience wrapper for the common case: a single
// x-api-key header. Returns the empty interceptor (a passthrough) when
// key is empty, so dev builds without an API key configured don't send
// an empty header.
func APIKey(key string) grpc.UnaryClientInterceptor {
	if key == "" {
		return passthrough
	}
	return Metadata([]string{"x-api-key", key}, nil)
}

// StreamMetadata returns a StreamClientInterceptor that injects fixed
// metadata pairs and optional per-RPC extras into the outgoing context
// before opening the stream. Empty key/value pairs are dropped.
func StreamMetadata(fixed []string, extras PairsFunc) grpc.StreamClientInterceptor {
	cleaned := dropEmptyPairs(fixed)
	return func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		pairs := cleaned
		if extras != nil {
			extra := dropEmptyPairs(extras(ctx, method))
			if len(extra) > 0 {
				combined := make([]string, 0, len(cleaned)+len(extra))
				combined = append(combined, cleaned...)
				combined = append(combined, extra...)
				pairs = combined
			}
		}
		if len(pairs) > 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, pairs...)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// StreamAPIKey is the streaming counterpart to APIKey: injects a single
// x-api-key header on every outbound stream, or returns a passthrough
// when key is empty. Never logs the key.
func StreamAPIKey(key string) grpc.StreamClientInterceptor {
	if key == "" {
		return streamPassthrough
	}
	return StreamMetadata([]string{"x-api-key", key}, nil)
}

func passthrough(
	ctx context.Context,
	method string,
	req, reply any,
	cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	return invoker(ctx, method, req, reply, cc, opts...)
}

func streamPassthrough(
	ctx context.Context,
	desc *grpc.StreamDesc,
	cc *grpc.ClientConn,
	method string,
	streamer grpc.Streamer,
	opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	return streamer(ctx, desc, cc, method, opts...)
}

func dropEmptyPairs(pairs []string) []string {
	if len(pairs) == 0 {
		return nil
	}
	out := make([]string, 0, len(pairs))
	for i := 0; i+1 < len(pairs); i += 2 {
		k, v := pairs[i], pairs[i+1]
		if k == "" || v == "" {
			continue
		}
		out = append(out, k, v)
	}
	return out
}
