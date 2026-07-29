package port

import "context"

type deliveryUserIDKey struct{}

// ContextWithDeliveryUserID attaches a recipient user id for wskit delivery
// spans started inside LocalSocketDispatcher.EmitLocal. Never put payload
// content in context.
func ContextWithDeliveryUserID(ctx context.Context, userID string) context.Context {
	if userID == "" {
		return ctx
	}
	return context.WithValue(ctx, deliveryUserIDKey{}, userID)
}

// DeliveryUserIDFromContext returns the optional user id set by
// ContextWithDeliveryUserID, or "" when absent.
func DeliveryUserIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(deliveryUserIDKey{}).(string)
	return v
}
