// TODO(cleanup): part of the temporary HELLO handshake feature; see
// hello.go's package doc for removal instructions.

package hello

import "encoding/base64"

// EncodeSessionID base64-encodes a raw session identifier for
// inclusion in the HELLO payload. The raw session value is never
// placed on the wire; this encoding is the boundary.
//
// Variant: StdEncoding (RFC 4648 — the `+/=` alphabet). Default
// over URLEncoding because the encoded value rides inside a JSON
// payload, not a URL path/query. If a future requirement embeds
// the value in URLs, switch to URLEncoding — one-line change.
//
// Note: base64 is encoding, NOT encryption. The boundary this
// function enforces is "no literal token value on the wire," which
// is the spec's stated requirement. If a future product
// requirement asks for confidentiality of the session id on the
// wire, that's an encryption concern (TLS provides it for the
// transport already; payload-level encryption would be a separate
// design) — out of scope here.
//
// Free function rather than an interface / strategy / configurable
// encoder: this is a one-line wrapper around a stdlib call. An
// interface would be three types for what base64.StdEncoding.
// EncodeToString already does.
func EncodeSessionID(raw string) string {
	return base64.StdEncoding.EncodeToString([]byte(raw))
}
