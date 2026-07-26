package nats

import (
	"fmt"
	"strings"
	"time"

	natsc "github.com/nats-io/nats.go"

	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/pkg/logger"
)

// buildOptions translates NATSConfig into nats.go Connect options,
// including reconnect/disconnect event handlers that log via pkg/logger.
func buildOptions(cfg config.NATSConfig) []natsc.Option {
	opts := []natsc.Option{
		natsc.Name(cfg.ClientName),
		natsc.Timeout(time.Duration(cfg.ConnectTimeoutSec) * time.Second),
		natsc.ReconnectWait(time.Duration(cfg.ReconnectWaitSec) * time.Second),
		natsc.MaxReconnects(cfg.MaxReconnects),
		natsc.PingInterval(time.Duration(cfg.PingIntervalSec) * time.Second),
		natsc.DisconnectErrHandler(func(_ *natsc.Conn, err error) {
			if err != nil {
				logger.Warn("nats disconnected", "err", err)
				return
			}
			logger.Warn("nats disconnected")
		}),
		natsc.ReconnectHandler(func(nc *natsc.Conn) {
			logger.Info("nats reconnected", "url", nc.ConnectedUrl())
		}),
		natsc.ClosedHandler(func(nc *natsc.Conn) {
			if err := nc.LastError(); err != nil {
				logger.Info("nats connection closed", "err", err)
				return
			}
			logger.Info("nats connection closed")
		}),
		natsc.ErrorHandler(func(_ *natsc.Conn, sub *natsc.Subscription, err error) {
			subject := ""
			if sub != nil {
				subject = sub.Subject
			}
			logger.Error("nats async error", "subject", subject, "err", err)
		}),
	}

	switch {
	case cfg.Token != "":
		opts = append(opts, natsc.Token(cfg.Token))
	case cfg.User != "":
		opts = append(opts, natsc.UserInfo(cfg.User, cfg.Password))
	}

	return opts
}

// connectURL joins the configured server list into the comma-separated
// form nats.Connect expects.
func connectURL(urls []string) string {
	return strings.Join(urls, ",")
}

// requireSubject rejects empty subjects early with a typed sentinel.
func requireSubject(subject string) error {
	if strings.TrimSpace(subject) == "" {
		return ErrEmptySubject
	}
	return nil
}

// wrapOp annotates an error with the operation and subject for callers.
func wrapOp(op, subject string, err error) error {
	if err == nil {
		return nil
	}
	if subject == "" {
		return fmt.Errorf("nats: %s: %w", op, err)
	}
	return fmt.Errorf("nats: %s subject=%s: %w", op, subject, err)
}
