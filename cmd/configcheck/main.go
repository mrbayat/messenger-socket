package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/matfagroup/confkit"
	"gopkg.in/yaml.v3"

	"socket-gateway-service/internal/config"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "configcheck failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	bootCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	opts, err := confkit.OptionsFromEnv()
	if err != nil {
		return err
	}
	loader, err := confkit.New(bootCtx, opts)
	if err != nil {
		return err
	}

	cfg, loadErr := config.Load(bootCtx, loader)
	fmt.Printf("reads: %d\n", loader.SecretReads())

	if err := loader.RevokeSelf(bootCtx); err != nil {
		if loadErr != nil {
			return fmt.Errorf("load: %w; revoke: %v", loadErr, err)
		}
		return fmt.Errorf("revoke: %w", err)
	}
	if loadErr != nil {
		return loadErr
	}
	_ = loader.Close()

	public, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	fmt.Printf("yaml: %s\n", cfg.YAMLPath)
	fmt.Println(string(public))
	fmt.Println("secrets:")
	printSecret("REDIS_HOST", cfg.Secrets.Redis.Host)
	printSecret("REDIS_PORT", cfg.Secrets.Redis.Port)
	printSecret("REDIS_PASSWORD", cfg.Secrets.Redis.Password)
	printSecret("REDIS_DB", cfg.Secrets.Redis.DB)
	printSecret("KAFKA_BROKERS", cfg.Secrets.Kafka.Brokers)
	printSecret("KAFKA_USERNAME", cfg.Secrets.Kafka.Username)
	printSecret("KAFKA_PASSWORD", cfg.Secrets.Kafka.Password)
	printSecret("OTEL_EXPORTER_OTLP_ENDPOINT", cfg.Secrets.Otel.ExporterOTLPEndpoint)
	printSecret("OTEL_SERVICE_VERSION", cfg.Secrets.Otel.ServiceVersion)
	printSecret("JWT_MOBILE_ACCESS_SECRET", cfg.Secrets.JWT.MobileAccessSecret)
	printSecret("USER_PRESENCE_GRPC_API_KEY", cfg.Secrets.GRPC.UserPresenceAPIKey)
	printSecret("USER_ACCOUNT_GRPC_API_KEY", cfg.Secrets.GRPC.UserAccountAPIKey)
	printSecret("MEDIA_GRPC_API_KEY", cfg.Secrets.GRPC.MediaAPIKey)
	printSecret("USER_DEVICE_CACHE_GRPC_API_KEY", cfg.Secrets.GRPC.UserDeviceCacheAPIKey)
	printSecret("DEVICE_EVENT_STORE_GRPC_API_KEY", cfg.Secrets.GRPC.DeviceEventStoreAPIKey)
	printSecret("MESSAGE_STATE_GRPC_API_KEY", cfg.Secrets.GRPC.MessageStateAPIKey)
	printSecret("GROUP_MESSAGING_GRPC_API_KEY", cfg.Secrets.GRPC.GroupMessagingAPIKey)
	printSecret("DEVICE_SYNC_GRPC_API_KEY", cfg.Secrets.GRPC.DeviceSyncAPIKey)
	printSecret("NATS_URL", cfg.Secrets.NATS.URL)
	printSecret("NATS_USER", cfg.Secrets.NATS.User)
	printSecret("NATS_PASSWORD", cfg.Secrets.NATS.Password)
	fmt.Println("revoked: ok")
	return nil
}

func printSecret(name, value string) {
	fmt.Printf("  %s: %s\n", name, config.MaskSecret(value))
}
