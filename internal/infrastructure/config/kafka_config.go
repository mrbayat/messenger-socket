package config

import "strconv"

// KafkaConfig describes the Kafka cluster and the gateway's identity within
// it. Brokers are accepted as a comma-separated string in env and decoded by
// Viper into a slice.
type KafkaConfig struct {
	Brokers       []string `mapstructure:"KAFKA_BROKERS"`
	ClientID      string   `mapstructure:"KAFKA_CLIENT_ID"`
	ConsumerGroup string   `mapstructure:"KAFKA_CONSUMER_GROUP"`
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
	return nil
}
