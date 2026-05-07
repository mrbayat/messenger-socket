package config

import (
	"strconv"
	"strings"
)

// KafkaSASLMechanism enumerates the SASL mechanisms the gateway supports.
// PLAIN is the simplest; SCRAM-SHA-256/512 are preferred where the broker
// has them enabled.
type KafkaSASLMechanism string

const (
	KafkaSASLPlain        KafkaSASLMechanism = "PLAIN"
	KafkaSASLScramSHA256  KafkaSASLMechanism = "SCRAM-SHA-256"
	KafkaSASLScramSHA512  KafkaSASLMechanism = "SCRAM-SHA-512"
)

// KafkaConfig describes the Kafka cluster, the gateway's identity, and
// the optional SASL/TLS credentials needed to authenticate against it.
// Brokers are accepted as a comma-separated string in env and decoded by
// Viper into a slice.
type KafkaConfig struct {
	Brokers       []string `mapstructure:"KAFKA_BROKERS"`
	ClientID      string   `mapstructure:"KAFKA_CLIENT_ID"`
	ConsumerGroup string   `mapstructure:"KAFKA_CONSUMER_GROUP"`

	SASLEnabled   bool               `mapstructure:"KAFKA_SASL_ENABLED"`
	SASLMechanism KafkaSASLMechanism `mapstructure:"KAFKA_SASL_MECHANISM"`
	SASLUsername  string             `mapstructure:"KAFKA_SASL_USERNAME"`
	SASLPassword  string             `mapstructure:"KAFKA_SASL_PASSWORD"`

	TLSEnabled            bool `mapstructure:"KAFKA_TLS_ENABLED"`
	TLSInsecureSkipVerify bool `mapstructure:"KAFKA_TLS_INSECURE_SKIP_VERIFY"`
}

// Validate enforces field presence. Broker reachability is verified later by
// the adapter's health check, not here.
func (c KafkaConfig) Validate() error {
	if len(c.Brokers) == 0 {
		return missingField("KAFKA_BROKERS")
	}
	for i, b := range c.Brokers {
		if b == "" {
			return invalidValue("KAFKA_BROKERS", "empty broker at index "+strconv.Itoa(i))
		}
	}
	if c.ClientID == "" {
		return missingField("KAFKA_CLIENT_ID")
	}
	if c.ConsumerGroup == "" {
		return missingField("KAFKA_CONSUMER_GROUP")
	}

	if c.SASLEnabled {
		mech := KafkaSASLMechanism(strings.ToUpper(string(c.SASLMechanism)))
		switch mech {
		case KafkaSASLPlain, KafkaSASLScramSHA256, KafkaSASLScramSHA512:
			// ok
		case "":
			return missingField("KAFKA_SASL_MECHANISM")
		default:
			return invalidValue("KAFKA_SASL_MECHANISM",
				"must be one of PLAIN, SCRAM-SHA-256, SCRAM-SHA-512")
		}
		if c.SASLUsername == "" {
			return missingField("KAFKA_SASL_USERNAME")
		}
		if c.SASLPassword == "" {
			return missingField("KAFKA_SASL_PASSWORD")
		}
	}
	return nil
}
