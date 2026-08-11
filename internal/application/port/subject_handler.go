package port

import "context"

// SubjectHandler is the contract every NATS-driven application
// service implements. The NATS ConsumerRunner opens QueueSubscribe
// subscriptions (shared queue group from NATS_CONSUMER_QUEUE_GROUP)
// for the union of every registered handler's Subject() and routes
// each inbound message to the matching handler.
//
// Mirrors TopicHandler for Kafka: Handle receives raw []byte so the
// application layer stays free of nats.go types. Adding a new NATS
// consumer is mechanical — implement SubjectHandler, register it in
// DI's provideSubjectHandlers slice.
type SubjectHandler interface {
	// Subject returns the NATS subject this handler consumes. One
	// handler per subject; the runner routes by subject name.
	Subject() string

	// Handle processes a single NATS message. subject is the concrete
	// published subject (not the subscription wildcard). Errors are
	// surfaced to the runner, which (per phase-current policy) logs
	// and continues — a poison message must not tear down the
	// subscription.
	Handle(ctx context.Context, subject string, value []byte) error
}
