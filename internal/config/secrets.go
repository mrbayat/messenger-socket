package config

// Secrets holds Vault-sourced strings only. Field names are domain names;
// the Vault key lives in the tag. Every tagged field is required.
//
// Paths (one KV read each):
//
//	shared/redis   shared/kafka   shared/otel
//	self/jwt       self/grpc      self/nats
//
// self/nats is not in the platform shared table — report to Vault ops
// (this gateway cannot start without NATS credentials).
type Secrets struct {
	Redis RedisSecrets
	Kafka KafkaSecrets
	Otel  OtelSecrets
	JWT   JWTSecrets
	GRPC  GRPCSecrets
	NATS  NATSSecrets
}

type RedisSecrets struct {
	Host     string `vault:"shared/redis:REDIS_HOST"`
	Port     string `vault:"shared/redis:REDIS_PORT"`
	Password string `vault:"shared/redis:REDIS_PASSWORD"`
	DB       string `vault:"shared/redis:REDIS_DB"`
}

type KafkaSecrets struct {
	Brokers  string `vault:"shared/kafka:KAFKA_BROKERS"`
	Username string `vault:"shared/kafka:KAFKA_USERNAME"`
	Password string `vault:"shared/kafka:KAFKA_PASSWORD"`
}

type OtelSecrets struct {
	ExporterOTLPEndpoint string `vault:"shared/otel:OTEL_EXPORTER_OTLP_ENDPOINT"`
	ServiceVersion       string `vault:"shared/otel:OTEL_SERVICE_VERSION"`
}

type JWTSecrets struct {
	MobileAccessSecret string `vault:"self/jwt:JWT_MOBILE_ACCESS_SECRET"`
}

type GRPCSecrets struct {
	UserPresenceAPIKey     string `vault:"self/grpc:USER_PRESENCE_GRPC_API_KEY"`
	UserAccountAPIKey      string `vault:"self/grpc:USER_ACCOUNT_GRPC_API_KEY"`
	MediaAPIKey            string `vault:"self/grpc:MEDIA_GRPC_API_KEY"`
	UserDeviceCacheAPIKey  string `vault:"self/grpc:USER_DEVICE_CACHE_GRPC_API_KEY"`
	DeviceEventStoreAPIKey string `vault:"self/grpc:DEVICE_EVENT_STORE_GRPC_API_KEY"`
	MessageStateAPIKey     string `vault:"self/grpc:MESSAGE_STATE_GRPC_API_KEY"`
	GroupAPIKey            string `vault:"self/grpc:GROUP_GRPC_API_KEY"`
}

type NATSSecrets struct {
	URL      string `vault:"self/nats:NATS_URL"`
	User     string `vault:"self/nats:NATS_USER"`
	Password string `vault:"self/nats:NATS_PASSWORD"`
}
