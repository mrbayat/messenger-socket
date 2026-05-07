package registry

import "errors"

// ErrConnectionExists is returned by ConnectionRegistry.Add when the id is
// already taken.
var ErrConnectionExists = errors.New("registry: connection id already registered")

// ErrConnectionNotFound is returned by Join when the connection has not
// been Add'd (or has already been Removed).
var ErrConnectionNotFound = errors.New("registry: connection not found")
