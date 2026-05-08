// Command gateway is the entry point of the api-gateway-websocket binary.
// It loads configuration, builds the dependency graph via Wire, runs
// startup health checks, and orchestrates graceful shutdown on SIGINT or
// SIGTERM.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const (
	exitCodeInit        = 1
	exitCodeHealthCheck = 2
	exitCodeRun         = 3
	shutdownTimeout     = 30 * time.Second
)

func main() {
	if err := run(); err != nil {
		var coded *exitErr
		if errors.As(err, &coded) {
			fmt.Fprintln(os.Stderr, coded.Error())
			os.Exit(coded.code)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run keeps main tiny. It returns *exitErr so each failure path can carry
// its own exit code without scattering os.Exit calls through the function.
func run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()

	a, cleanup, err := initializeApp(ctx)
	if err != nil {
		return &exitErr{code: exitCodeInit, msg: "init", err: err}
	}
	defer cleanup()

	if err := a.healthCheckAll(ctx); err != nil {
		return &exitErr{code: exitCodeHealthCheck, msg: "health-check", err: err}
	}

	a.registerHandlers()

	fmt.Fprintf(os.Stderr, "gateway: started; env=%s port=%d socket.io=%s\n",
		a.Cfg.App.Env, a.Cfg.App.Port, a.Cfg.SocketIO.Path)

	if err := a.runUntilDone(ctx); err != nil {
		return &exitErr{code: exitCodeRun, msg: "run", err: err}
	}

	// Bound total shutdown time. If an adapter hangs (e.g. Kafka rebalance
	// in flight), the timer fires and main returns; the leaked goroutine
	// dies with the process.
	done := make(chan error, 1)
	go func() { done <- a.shutdown() }()
	select {
	case err := <-done:
		if err != nil {
			fmt.Fprintf(os.Stderr, "gateway: shutdown: %v\n", err)
		}
	case <-time.After(shutdownTimeout):
		fmt.Fprintf(os.Stderr, "gateway: shutdown timed out after %s\n", shutdownTimeout)
	}
	return nil
}

type exitErr struct {
	code int
	msg  string
	err  error
}

func (e *exitErr) Error() string { return fmt.Sprintf("gateway: %s: %v", e.msg, e.err) }
func (e *exitErr) Unwrap() error { return e.err }
