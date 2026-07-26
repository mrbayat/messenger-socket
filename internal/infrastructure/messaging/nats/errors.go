// Package nats adapts nats.go to the application's Publisher port
// and SubjectHandler consumer runner.
package nats

import "errors"

// ErrClientClosed is returned by Client methods called after Close/Drain.
var ErrClientClosed = errors.New("nats: client is closed")

// ErrEmptySubject is returned when Publish / QueueSubscribe is called
// with an empty subject.
var ErrEmptySubject = errors.New("nats: subject is empty")

// ErrEmptyQueueGroup is returned when QueueSubscribe is called with an
// empty queue-group name.
var ErrEmptyQueueGroup = errors.New("nats: queue group is empty")
