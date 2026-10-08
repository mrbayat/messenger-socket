package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func blockUntilDone(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func returnCtxErr(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func runAsync(ctx context.Context, components ...func(context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- runComponents(ctx, components...) }()
	return done
}

func waitResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("runComponents did not return")
		return nil
	}
}

func TestRunComponents_CancelIsGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := runAsync(ctx,
		blockUntilDone,
		returnCtxErr,
		blockAfterStart(func(context.Context) error {
			close(started)
			return nil
		}),
	)

	<-started
	select {
	case err := <-done:
		t.Fatalf("returned before cancel: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	assert.NoError(t, waitResult(t, done))
}

func TestRunComponents_WrappedCanceledAfterShutdownIsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, func(ctx context.Context) error {
		<-ctx.Done()
		return fmt.Errorf("consumer: %w", ctx.Err())
	})
	cancel()
	assert.NoError(t, waitResult(t, done))
}

func TestRunComponents_RealErrorIsReturned(t *testing.T) {
	boom := errors.New("kafka down")
	done := runAsync(context.Background(),
		blockUntilDone,
		returnCtxErr,
		func(context.Context) error { return boom },
	)
	assert.ErrorIs(t, waitResult(t, done), boom)
}

func TestRunComponents_CanceledWithoutShutdownIsAnError(t *testing.T) {
	done := runAsync(context.Background(),
		blockUntilDone,
		func(context.Context) error { return context.Canceled },
	)
	assert.ErrorIs(t, waitResult(t, done), context.Canceled)
}

func TestBlockAfterStart_StartErrorIsReturned(t *testing.T) {
	boom := errors.New("subscribe failed")
	err := blockAfterStart(func(context.Context) error { return boom })(context.Background())
	assert.ErrorIs(t, err, boom)
}

func TestExitCode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, runComponents(ctx, returnCtxErr))

	tests := []struct {
		name string
		err  error
		want int
	}{
		{"graceful shutdown", runComponents(ctx, returnCtxErr), 0},
		{"run failure", &exitErr{code: exitCodeRun, msg: "run", err: errors.New("x")}, exitCodeRun},
		{"init failure", &exitErr{code: exitCodeInit, msg: "init", err: errors.New("x")}, exitCodeInit},
		{"wrapped exitErr", fmt.Errorf("outer: %w", &exitErr{code: exitCodeHealthCheck, err: errors.New("x")}), exitCodeHealthCheck},
		{"plain error", errors.New("x"), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, exitCode(tt.err))
		})
	}
}
