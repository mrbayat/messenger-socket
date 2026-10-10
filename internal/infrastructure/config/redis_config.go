package config

import "time"

// RedisConfig captures connection settings and pool tuning for the go-redis
// client. Defaults are deliberately omitted: every value comes from env.
type RedisConfig struct {
	Addr         string `mapstructure:"REDIS_ADDR"`
	Password     string `mapstructure:"REDIS_PASSWORD"`
	DB           int    `mapstructure:"REDIS_DB"`
	PoolSize     int    `mapstructure:"REDIS_POOL_SIZE"`
	MinIdleConns int    `mapstructure:"REDIS_MIN_IDLE_CONNS"`

	// Zero means the go-redis default; the YAML loader requires all four.
	DialTimeout  time.Duration `mapstructure:"-"`
	ReadTimeout  time.Duration `mapstructure:"-"`
	WriteTimeout time.Duration `mapstructure:"-"`
	PoolTimeout  time.Duration `mapstructure:"-"`
}

// RedisTTLConfig is the lifetime of Redis keys this process writes
// (except routing lease/conn/reap_lock and ratelimit.key_ttl).
type RedisTTLConfig struct {
	AdminOnlineDevice   time.Duration
	PresenceSubscribers time.Duration
	CallRoom            time.Duration
	CallMembers         time.Duration
	BootstrapSession    time.Duration
	BootstrapBatch      time.Duration
	DirectMessageID     time.Duration
}

// Validate enforces field presence and pool-sizing sanity. Password is
// intentionally optional because dev clusters often run unauthenticated.
func (c RedisConfig) Validate() error {
	if c.Addr == "" {
		return missingField("REDIS_ADDR")
	}
	if c.DB < 0 {
		return invalidValue("REDIS_DB", "must be >= 0")
	}
	if c.PoolSize <= 0 {
		return invalidValue("REDIS_POOL_SIZE", "must be > 0")
	}
	if c.MinIdleConns < 0 || c.MinIdleConns > c.PoolSize {
		return invalidValue("REDIS_MIN_IDLE_CONNS", "must be in range 0..REDIS_POOL_SIZE")
	}
	if c.DialTimeout < 0 || c.ReadTimeout < 0 || c.WriteTimeout < 0 || c.PoolTimeout < 0 {
		return invalidValue("redis.timeouts", "must be >= 0")
	}
	return nil
}
