// Package kafka adapts IBM/sarama to the application's EventPublisher and
// EventConsumer ports.
package kafka

import "errors"

// ErrProducerClosed is returned by Producer methods called after Close.
var ErrProducerClosed = errors.New("kafka: producer is closed")

// ErrConsumerClosed is returned by Consumer methods called after Close.
var ErrConsumerClosed = errors.New("kafka: consumer is closed")
