package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// OTELConfig holds OpenTelemetry settings loaded via Viper from .env / OS env.
// Values are passed explicitly to otelkit.New — the OTLP exporter env vars are
// unset before New so the SDK does not double-read a conflicting endpoint form.
type OTELConfig struct {
	ServiceName       string  `mapstructure:"OTEL_SERVICE_NAME"`
	ServiceNamespace  string  `mapstructure:"OTEL_SERVICE_NAMESPACE"`
	ServiceVersion    string  `mapstructure:"OTEL_SERVICE_VERSION"`
	Environment       string  `mapstructure:"OTEL_DEPLOYMENT_ENVIRONMENT"`
	OTLPEndpoint      string  `mapstructure:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	OTLPInsecure      bool    `mapstructure:"OTEL_EXPORTER_OTLP_INSECURE"`
	OTLPHeaders       string  `mapstructure:"OTEL_EXPORTER_OTLP_HEADERS"`
	TracesSamplerArg  float64 `mapstructure:"OTEL_TRACES_SAMPLER_ARG"`
	MetricExportMS    int     `mapstructure:"OTEL_METRIC_EXPORT_INTERVAL"`
	ExportTimeoutMS   int     `mapstructure:"OTEL_EXPORT_TIMEOUT"`
}

// Validate ensures required OTEL fields are present and well-formed.
func (c OTELConfig) Validate() error {
	if strings.TrimSpace(c.ServiceName) == "" {
		return missingField("OTEL_SERVICE_NAME")
	}
	if strings.TrimSpace(c.OTLPEndpoint) == "" {
		return missingField("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	if c.TracesSamplerArg < 0 || c.TracesSamplerArg > 1 {
		return invalidValue("OTEL_TRACES_SAMPLER_ARG", "must be in range 0.0..1.0")
	}
	return nil
}

// MetricInterval returns the metric export interval, defaulting to 15s.
func (c OTELConfig) MetricInterval() time.Duration {
	if c.MetricExportMS <= 0 {
		return 15 * time.Second
	}
	return time.Duration(c.MetricExportMS) * time.Millisecond
}

// ExportTimeout returns the OTLP export timeout, defaulting to 10s.
func (c OTELConfig) ExportTimeout() time.Duration {
	if c.ExportTimeoutMS <= 0 {
		return 10 * time.Second
	}
	return time.Duration(c.ExportTimeoutMS) * time.Millisecond
}

// NormalizedEndpoint strips an http:// or https:// scheme so the value is
// suitable for otelkit / otlptracegrpc.WithEndpoint (host:port).
func (c OTELConfig) NormalizedEndpoint() string {
	endpoint := strings.TrimSpace(c.OTLPEndpoint)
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

// EndpointIsHTTPS reports whether the configured endpoint used an https:// scheme.
func (c OTELConfig) EndpointIsHTTPS() bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(c.OTLPEndpoint)), "https://")
}

// HeadersMap parses OTEL_EXPORTER_OTLP_HEADERS (comma-separated k=v pairs).
func (c OTELConfig) HeadersMap() (map[string]string, error) {
	raw := strings.TrimSpace(c.OTLPHeaders)
	if raw == "" {
		return map[string]string{}, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("OTEL_EXPORTER_OTLP_HEADERS: invalid pair %q (want key=value)", part)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}

// ParseSamplerArg is a helper for tests / defaults when the float arrives as a string.
func ParseSamplerArg(s string, fallback float64) float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fallback
	}
	return f
}
