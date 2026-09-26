package config

import (
	"os"
	"strings"
)

// NormalizeOTLPEndpoint strips http:// or https:// so the value is
// host:port for otelkit / otlptracegrpc.WithEndpoint.
func NormalizeOTLPEndpoint(endpoint string) string {
	endpoint = strings.TrimSpace(endpoint)
	lower := strings.ToLower(endpoint)
	switch {
	case strings.HasPrefix(lower, "https://"):
		return endpoint[len("https://"):]
	case strings.HasPrefix(lower, "http://"):
		return endpoint[len("http://"):]
	default:
		return endpoint
	}
}

// EndpointIsHTTPS reports whether the configured endpoint used https://.
func EndpointIsHTTPS(endpoint string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(endpoint)), "https://")
}

// ClearOTLPProcessEnv unsets OTLP exporter env vars so the OpenTelemetry
// SDK does not double-read a URL-shaped endpoint after Load.
func ClearOTLPProcessEnv() {
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_INSECURE")
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_HEADERS")
}
