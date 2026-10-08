// Command gateway is the entry point of the api-gateway-websocket binary.
// It loads configuration, builds the dependency graph via Wire, runs
// startup health checks, and orchestrates graceful shutdown on SIGINT or
// SIGTERM.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/matfagroup/otelkit"
	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/infrastructure/config"
)

const (
	exitCodeInit        = 1
	exitCodeHealthCheck = 2
	exitCodeRun         = 3
	shutdownTimeout     = 30 * time.Second
)

func main() {
	err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if code := exitCode(err); code != 0 {
		os.Exit(code)
	}
}

// exitCode maps run's result to the process exit code: nil (graceful
// shutdown) is 0, an *exitErr carries its own code, anything else is 1.
func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var coded *exitErr
	if errors.As(err, &coded) {
		return coded.code
	}
	return 1
}

// run keeps main tiny. It returns *exitErr so each failure path can carry
// its own exit code without scattering os.Exit calls through the function.
func run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()

	bootCfg, cfg, err := loadProcessConfig()
	if err != nil {
		return &exitErr{code: exitCodeInit, msg: "config", err: err}
	}
	slog.Info("config loaded",
		slog.String("yaml", bootCfg.YAMLPath),
		slog.String("env", cfg.App.Env),
		logkit.Component("main"),
	)

	provider, err := otelkit.New(ctx, toOtelkitConfig(cfg.OTEL))
	if err != nil {
		return &exitErr{code: exitCodeInit, msg: "otelkit setup", err: err}
	}

	a, cleanup, err := initializeApp(ctx, cfg)
	if err != nil {
		_ = provider.Shutdown(context.Background())
		return &exitErr{code: exitCodeInit, msg: "init", err: err}
	}
	defer cleanup()

	if err := a.healthCheckAll(ctx); err != nil {
		_ = provider.Shutdown(context.Background())
		return &exitErr{code: exitCodeHealthCheck, msg: "health-check", err: err}
	}

	a.registerHandlers()

	slog.InfoContext(ctx, "gateway started",
		slog.String("env", a.Cfg.App.Env),
		slog.Int("port", a.Cfg.App.Port),
		slog.String("socket.io", a.Cfg.SocketIO.Path),
		logkit.Component("main"),
	)

	if err := a.runUntilDone(ctx); err != nil {
		return &exitErr{code: exitCodeRun, msg: "run", err: err}
	}

	done := make(chan error, 1)
	go func() {
		shutdownErr := a.shutdown()
		// provider.Shutdown MUST be the very last step so all
		// in-flight spans/logs/metrics are flushed to OTLP.
		otelErr := provider.Shutdown(context.Background())
		done <- errors.Join(shutdownErr, otelErr)
	}()
	select {
	case err := <-done:
		if err != nil {
			slog.ErrorContext(ctx, "gateway shutdown error",
				slog.String("error", err.Error()),
				logkit.Component("main"),
			)
		}
	case <-time.After(shutdownTimeout):
		slog.ErrorContext(ctx, "gateway shutdown timed out",
			slog.Duration("timeout", shutdownTimeout),
			logkit.Component("main"),
		)
	}
	return nil
}

// toOtelkitConfig maps the Viper-loaded OTELConfig onto otelkit.Config.
// The endpoint is normalized to host:port (scheme stripped).
func toOtelkitConfig(c config.OTELConfig) otelkit.Config {
	insecure := c.OTLPInsecure
	// Match otelkit.LoadConfig: an https:// scheme implies TLS when the
	// operator did not force insecure (default true is for http://).
	if c.EndpointIsHTTPS() {
		insecure = false
	}
	headers, err := c.HeadersMap()
	if err != nil {
		headers = map[string]string{}
	}
	version := strings.TrimSpace(c.ServiceVersion)
	if version == "" {
		version = "0.0.0"
	}
	env := strings.TrimSpace(c.Environment)
	if env == "" {
		env = "development"
	}
	return otelkit.Config{
		ServiceName:        strings.TrimSpace(c.ServiceName),
		ServiceVersion:     version,
		Environment:        env,
		Namespace:          strings.TrimSpace(c.ServiceNamespace),
		OTLPEndpoint:       c.NormalizedEndpoint(),
		OTLPInsecure:       insecure,
		OTLPHeaders:        headers,
		SampleRatio:        c.TracesSamplerArg,
		MetricInterval:     c.MetricInterval(),
		ExportTimeout:      c.ExportTimeout(),
		ResourceAttributes: map[string]string{},
	}
}

type exitErr struct {
	code int
	msg  string
	err  error
}

func (e *exitErr) Error() string { return fmt.Sprintf("gateway: %s: %v", e.msg, e.err) }
func (e *exitErr) Unwrap() error { return e.err }
