// Package block holds the gateway's block-graph domain types.
// Pure Go — no infrastructure imports.
//
// The block graph is consumed cache-only: a user's blocks live in a
// Redis SET (key block:user:{userID}) whose members are the blocked
// user IDs, written by an upstream service that owns the graph. There
// is no JSON payload type here anymore — membership is the whole
// contract — so this package carries only the validation sentinels in
// errors.go.
package block
