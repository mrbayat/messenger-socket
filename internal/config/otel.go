package config

import "os"

// ClearOTLPProcessEnv unsets OTLP exporter env vars so the OpenTelemetry
// SDK does not double-read a URL-shaped endpoint after Load.
func ClearOTLPProcessEnv() {
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_INSECURE")
	_ = os.Unsetenv("OTEL_EXPORTER_OTLP_HEADERS")
}
