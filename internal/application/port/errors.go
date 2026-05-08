package port

import "errors"

// ErrUnauthorized is returned by Authenticator implementations when a token
// fails verification. The transport layer maps this to a clean handshake
// rejection.
var ErrUnauthorized = errors.New("port: unauthorized")
