package config

// Config is the runtime configuration object consumed by adapters.
// It is populated by internal/config.ToInfra after Vault + YAML load.
type Config struct {
	App                AppConfig
	Redis              RedisConfig
	RedisTTL           RedisTTLConfig
	Kafka              KafkaConfig
	NATS               NATSConfig
	SocketIO           SocketIOConfig
	GRPC               GRPCConfig
	AsyncRunner        AsyncRunnerConfig
	NotificationBuffer NotificationBufferConfig
	DeviceReplay       DeviceReplayConfig
	Bootstrap          BootstrapConfig
	Identify           IdentifyConfig
	Auth               AuthConfig
	JWT                JWTConfig
	RateLimit          RateLimitConfig
	Routing            RoutingConfig
	OTEL               OTELConfig
}

// Validate runs Validate on every sub-config and returns the first failure.
func (c Config) Validate() error {
	if err := c.App.Validate(); err != nil {
		return err
	}
	if err := c.Redis.Validate(); err != nil {
		return err
	}
	if err := c.Kafka.Validate(); err != nil {
		return err
	}
	if err := c.NATS.Validate(); err != nil {
		return err
	}
	if err := c.SocketIO.Validate(); err != nil {
		return err
	}
	if err := c.GRPC.Validate(); err != nil {
		return err
	}
	if err := c.AsyncRunner.Validate(); err != nil {
		return err
	}
	if err := c.NotificationBuffer.Validate(); err != nil {
		return err
	}
	if err := c.DeviceReplay.Validate(); err != nil {
		return err
	}
	if err := c.Routing.Validate(); err != nil {
		return err
	}
	if err := c.OTEL.Validate(); err != nil {
		return err
	}
	return nil
}

func AppCfg(c *Config) AppConfig                 { return c.App }
func RedisCfg(c *Config) RedisConfig             { return c.Redis }
func RedisTTLCfg(c *Config) RedisTTLConfig       { return c.RedisTTL }
func KafkaCfg(c *Config) KafkaConfig             { return c.Kafka }
func NatsCfg(c *Config) NATSConfig               { return c.NATS }
func SocketIOCfg(c *Config) SocketIOConfig       { return c.SocketIO }
func GRPCCfg(c *Config) GRPCConfig               { return c.GRPC }
func AsyncRunnerCfg(c *Config) AsyncRunnerConfig { return c.AsyncRunner }
func NotificationBufferCfg(c *Config) NotificationBufferConfig {
	return c.NotificationBuffer
}
func DeviceReplayCfg(c *Config) DeviceReplayConfig { return c.DeviceReplay }
func BootstrapCfg(c *Config) BootstrapConfig       { return c.Bootstrap }
func IdentifyCfg(c *Config) IdentifyConfig         { return c.Identify }
func AuthCfg(c *Config) AuthConfig                 { return c.Auth }
func JWTCfg(c *Config) JWTConfig                   { return c.JWT }
func RateLimitCfg(c *Config) RateLimitConfig       { return c.RateLimit }
func RoutingCfg(c *Config) RoutingConfig           { return c.Routing }
func OTELCfg(c *Config) OTELConfig                 { return c.OTEL }
