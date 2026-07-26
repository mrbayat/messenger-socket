// Package nats adapts nats.go to the application's Publisher port.
package nats

import "errors"

// ErrClientClosed is returned by Client methods called after Close/Drain.
var ErrClientClosed = errors.New("nats: client is closed")

// ErrEmptySubject is returned when Publish is called with an empty subject.
var ErrEmptySubject = errors.New("nats: subject is empty")
