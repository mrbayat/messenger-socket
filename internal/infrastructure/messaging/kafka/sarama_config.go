package kafka

import (
	"github.com/IBM/sarama"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// buildConfig assembles a *sarama.Config tuned for a high-throughput gateway:
//   - Idempotent, all-acks producer with retries — no message loss, no dupes.
//   - Snappy compression — good CPU/ratio balance, broadly supported.
//   - Sticky group rebalance — minimises partition shuffling on rejoin.
//   - OffsetOldest initial — safer default; switch to newest in later phases
//     once consumer-group offsets are reliably committed in production.
func buildConfig(cfg config.KafkaConfig) *sarama.Config {
	c := sarama.NewConfig()
	c.Version = sarama.V3_5_0_0
	c.ClientID = cfg.ClientID

	// Producer hardening.
	c.Producer.Idempotent = true
	c.Producer.RequiredAcks = sarama.WaitForAll
	c.Net.MaxOpenRequests = 1 // required when Idempotent = true
	c.Producer.Retry.Max = 5
	c.Producer.Compression = sarama.CompressionSnappy
	c.Producer.MaxMessageBytes = 1_000_000
	c.Producer.Return.Errors = true
	c.Producer.Return.Successes = false

	// Consumer-group config.
	c.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategySticky(),
	}
	c.Consumer.Offsets.Initial = sarama.OffsetOldest
	c.Consumer.Return.Errors = true

	return c
}
