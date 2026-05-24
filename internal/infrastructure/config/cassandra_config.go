package config

import (
	"regexp"
	"time"
)

// keyspaceNamePattern restricts CASSANDRA_KEYSPACE to characters
// safe to splice into the auto-create CQL statement
// (CREATE KEYSPACE IF NOT EXISTS <name> WITH ...). Cassandra
// identifiers can be quoted to allow more, but the safe-by-default
// surface is alphanumeric + underscore, not starting with a digit.
// This is the same shape both the gocql driver and the project's
// keyspace conventions use.
var keyspaceNamePattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// CassandraConfig captures everything needed to construct a tuned
// gocql cluster + session. Every value comes from environment
// variables; no hardcoded fallbacks beyond what gocql's library
// defaults apply when fields are zero.
//
// Required fields:
//   - Hosts (CASSANDRA_HOSTS, comma-separated)
//   - Keyspace (CASSANDRA_KEYSPACE; assumed to exist — keyspace
//     creation is an operator concern, not an application concern)
//
// Optional features:
//   - Auth: enabled only when BOTH Username and Password are set
//   - TLS: enabled only when TLSEnabled is true
//   - DC-aware routing: enabled only when Datacenter is set
//
// Sensitive fields (Username, Password, TLS key paths) MUST NEVER
// appear in any log line. The adapter follows the project-wide
// convention of returning errors rather than logging internally,
// so this discipline is structural.
type CassandraConfig struct {
	// Cluster connection
	Hosts      []string `mapstructure:"CASSANDRA_HOSTS"`
	Port       int      `mapstructure:"CASSANDRA_PORT"`
	Keyspace   string   `mapstructure:"CASSANDRA_KEYSPACE"`
	Datacenter string   `mapstructure:"CASSANDRA_DATACENTER"`

	// Authentication (optional; both must be set to enable auth)
	Username string `mapstructure:"CASSANDRA_USERNAME"`
	Password string `mapstructure:"CASSANDRA_PASSWORD"`

	// TLS (optional)
	TLSEnabled            bool   `mapstructure:"CASSANDRA_TLS_ENABLED"`
	TLSCAPath             string `mapstructure:"CASSANDRA_TLS_CA_PATH"`
	TLSCertPath           string `mapstructure:"CASSANDRA_TLS_CERT_PATH"`
	TLSKeyPath            string `mapstructure:"CASSANDRA_TLS_KEY_PATH"`
	TLSInsecureSkipVerify bool   `mapstructure:"CASSANDRA_TLS_INSECURE_SKIP_VERIFY"`

	// Consistency
	Consistency       string `mapstructure:"CASSANDRA_CONSISTENCY"`
	SerialConsistency string `mapstructure:"CASSANDRA_SERIAL_CONSISTENCY"`

	// Timeouts
	ConnectTimeout time.Duration `mapstructure:"CASSANDRA_CONNECT_TIMEOUT"`
	Timeout        time.Duration `mapstructure:"CASSANDRA_TIMEOUT"`
	WriteTimeout   time.Duration `mapstructure:"CASSANDRA_WRITE_TIMEOUT"`

	// Connection pool — gocql connections per host
	NumConns int `mapstructure:"CASSANDRA_NUM_CONNS"`

	// ReplicationFactor is used when the application auto-creates
	// the keyspace at startup (CREATE KEYSPACE IF NOT EXISTS). If
	// the keyspace already exists, this value is ignored — the
	// pre-existing replication settings are preserved.
	//
	// Replication strategy is derived from Datacenter:
	//   - Datacenter == ""  → SimpleStrategy with this factor
	//   - Datacenter != ""  → NetworkTopologyStrategy with
	//                          {<datacenter>: this factor}
	//
	// Production deployments typically use NetworkTopologyStrategy
	// with replication >= 3 per DC; dev clusters often run
	// SimpleStrategy with factor 1.
	ReplicationFactor int `mapstructure:"CASSANDRA_REPLICATION_FACTOR"`

	// Retry policy — exponential backoff bounds
	RetryNumRetries  int           `mapstructure:"CASSANDRA_RETRY_NUM_RETRIES"`
	RetryMinInterval time.Duration `mapstructure:"CASSANDRA_RETRY_MIN_INTERVAL"`
	RetryMaxInterval time.Duration `mapstructure:"CASSANDRA_RETRY_MAX_INTERVAL"`
}

// Validate enforces field presence and pool/timeout sanity. Auth
// and TLS are optional (Validate doesn't require them); when
// partially configured, the cluster builder will surface a clearer
// error than Validate could.
//
// TLSInsecureSkipVerify is permitted but a separate cross-cutting
// concern (warn during deploy review) — the validator can't tell
// dev from prod.
func (c CassandraConfig) Validate() error {
	if len(c.Hosts) == 0 {
		return missingField("CASSANDRA_HOSTS")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return invalidValue("CASSANDRA_PORT", "must be in range 1..65535")
	}
	if c.Keyspace == "" {
		return missingField("CASSANDRA_KEYSPACE")
	}
	// Keyspace name format guard. The application auto-creates the
	// keyspace at startup by splicing this value into a CREATE
	// KEYSPACE IF NOT EXISTS statement; restricting the allowed
	// characters keeps that splicing safe (no quoting needed, no
	// injection surface).
	if !keyspaceNamePattern.MatchString(c.Keyspace) {
		return invalidValue("CASSANDRA_KEYSPACE", "must match ^[a-zA-Z_][a-zA-Z0-9_]*$ (alphanumeric + underscore, not starting with a digit)")
	}
	if c.Consistency == "" {
		return missingField("CASSANDRA_CONSISTENCY")
	}
	if c.SerialConsistency == "" {
		return missingField("CASSANDRA_SERIAL_CONSISTENCY")
	}
	if c.ConnectTimeout <= 0 {
		return invalidValue("CASSANDRA_CONNECT_TIMEOUT", "must be > 0")
	}
	if c.Timeout <= 0 {
		return invalidValue("CASSANDRA_TIMEOUT", "must be > 0")
	}
	if c.WriteTimeout <= 0 {
		return invalidValue("CASSANDRA_WRITE_TIMEOUT", "must be > 0")
	}
	if c.NumConns <= 0 {
		return invalidValue("CASSANDRA_NUM_CONNS", "must be > 0")
	}
	if c.ReplicationFactor <= 0 {
		return invalidValue("CASSANDRA_REPLICATION_FACTOR", "must be > 0")
	}
	if c.RetryNumRetries < 0 {
		return invalidValue("CASSANDRA_RETRY_NUM_RETRIES", "must be >= 0")
	}
	if c.RetryMinInterval <= 0 {
		return invalidValue("CASSANDRA_RETRY_MIN_INTERVAL", "must be > 0")
	}
	if c.RetryMaxInterval <= 0 || c.RetryMaxInterval < c.RetryMinInterval {
		return invalidValue("CASSANDRA_RETRY_MAX_INTERVAL", "must be > 0 and >= CASSANDRA_RETRY_MIN_INTERVAL")
	}

	// Auth: enforce all-or-nothing (avoid the half-configured silent
	// no-auth path that surprises operators in staging).
	if (c.Username == "") != (c.Password == "") {
		return invalidValue("CASSANDRA_USERNAME/CASSANDRA_PASSWORD", "both must be set to enable auth, or both empty to disable")
	}

	// TLS: if enabled, CA path must be set (client cert/key remain
	// optional — only required for mutual TLS).
	if c.TLSEnabled && c.TLSCAPath == "" {
		return missingField("CASSANDRA_TLS_CA_PATH")
	}
	if (c.TLSCertPath == "") != (c.TLSKeyPath == "") {
		return invalidValue("CASSANDRA_TLS_CERT_PATH/CASSANDRA_TLS_KEY_PATH", "both must be set for mutual TLS, or both empty for server-auth-only TLS")
	}

	return nil
}
