package kafka

import (
	"crypto/tls"
	"strings"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// buildConfig assembles a *sarama.Config tuned for a high-throughput gateway:
//   - Idempotent, all-acks producer with retries — no message loss, no dupes.
//   - Snappy compression — good CPU/ratio balance, broadly supported.
//   - Sticky group rebalance — minimises partition shuffling on rejoin.
//   - OffsetOldest initial — safer default; switch to newest in later phases
//     once consumer-group offsets are reliably committed in production.
//   - Optional SASL (PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512) and TLS, both
//     toggled by env so the same binary boots against authenticated clusters
//     and dev clusters without code changes.
func buildConfig(cfg config.KafkaConfig) *sarama.Config {
	c := sarama.NewConfig()
	c.Version = sarama.V3_5_0_0
	c.ClientID = cfg.ClientID

	c.Producer.Idempotent = true
	c.Producer.RequiredAcks = sarama.WaitForAll
	c.Net.MaxOpenRequests = 1
	c.Producer.Retry.Max = 5
	c.Producer.Compression = sarama.CompressionSnappy
	c.Producer.MaxMessageBytes = 1_000_000
	c.Producer.Return.Errors = true
	c.Producer.Return.Successes = false

	c.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategySticky(),
	}
	c.Consumer.Offsets.Initial = sarama.OffsetOldest
	c.Consumer.Return.Errors = true

	if cfg.SASLEnabled {
		c.Net.SASL.Enable = true
		c.Net.SASL.User = cfg.SASLUsername
		c.Net.SASL.Password = cfg.SASLPassword
		c.Net.SASL.Handshake = true

		switch config.KafkaSASLMechanism(strings.ToUpper(string(cfg.SASLMechanism))) {
		case config.KafkaSASLPlain:
			c.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		case config.KafkaSASLScramSHA256:
			c.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			c.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &scramClient{HashGeneratorFcn: scram.SHA256}
			}
		case config.KafkaSASLScramSHA512:
			c.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			c.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
				return &scramClient{HashGeneratorFcn: scram.SHA512}
			}
		}
	}

	if cfg.TLSEnabled {
		c.Net.TLS.Enable = true
		c.Net.TLS.Config = &tls.Config{
			InsecureSkipVerify: cfg.TLSInsecureSkipVerify,
		}
	}

	return c
}

// scramClient is the small adapter sarama needs between its SCRAM hook and
// the xdg-go/scram client implementation. The shape is fixed by sarama's
// SCRAMClient interface.
type scramClient struct {
	*scram.Client
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

func (s *scramClient) Begin(user, pass, authzID string) error {
	cli, err := s.HashGeneratorFcn.NewClient(user, pass, authzID)
	if err != nil {
		return err
	}
	s.Client = cli
	s.ClientConversation = s.Client.NewConversation()
	return nil
}

func (s *scramClient) Step(challenge string) (string, error) {
	return s.ClientConversation.Step(challenge)
}

func (s *scramClient) Done() bool {
	return s.ClientConversation.Done()
}
