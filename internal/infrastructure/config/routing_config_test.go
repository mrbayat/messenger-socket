package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func validRoutingConfig() RoutingConfig {
	return DefaultRoutingConfig()
}

func TestRoutingConfigValid(t *testing.T) {
	if err := validRoutingConfig().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestRoutingConfigRejectsBad(t *testing.T) {
	cases := map[string]func(*RoutingConfig){
		"shards<1":            func(c *RoutingConfig) { c.InboxShards = 0 },
		"queue<1":             func(c *RoutingConfig) { c.InboxQueueSize = 0 },
		"leaseTTL<=0":         func(c *RoutingConfig) { c.LeaseTTL = 0 },
		"renew>ttl/2":         func(c *RoutingConfig) { c.LeaseRenew = 10 * time.Second }, // ttl=15 -> ttl/2=7.5
		"grace<=0":            func(c *RoutingConfig) { c.ReapGrace = 0 },
		"scan<=0":             func(c *RoutingConfig) { c.ReapScan = 0 },
		"connTTL<=leaseTTL":   func(c *RoutingConfig) { c.ConnTTL = 15 * time.Second },
		"connTTL<factor*beat": func(c *RoutingConfig) { c.ConnTTL = 40 * time.Second }, // 2*30=60 > 40
		"resolveTTL<=0":       func(c *RoutingConfig) { c.ResolveCacheTTL = 0 },
		"dedupTTL<=0":         func(c *RoutingConfig) { c.DedupTTL = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validRoutingConfig()
			mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected rejection for %s", name)
			}
		})
	}
}

// TestRoutingMapstructureTagsInEnvKeys guards the Load() contract: every
// ROUTING_* field must be listed in envKeys or BindEnv will miss it.
func TestRoutingMapstructureTagsInEnvKeys(t *testing.T) {
	listed := make(map[string]struct{}, len(envKeys))
	for _, k := range envKeys {
		listed[k] = struct{}{}
	}
	rt := reflect.TypeOf(RoutingConfig{})
	for i := 0; i < rt.NumField(); i++ {
		tag := rt.Field(i).Tag.Get("mapstructure")
		if tag == "" {
			t.Fatalf("field %s missing mapstructure tag", rt.Field(i).Name)
		}
		if _, ok := listed[tag]; !ok {
			t.Errorf("ROUTING field %s tag %q not in envKeys", rt.Field(i).Name, tag)
		}
	}
}

// TestLoad_RoutingEnvOverridesDefaults asserts Load() is env-driven for
// routing (defaults from DefaultRoutingConfig; env wins). Chdirs to the
// module root so Viper's `.env` path resolves like process startup.
func TestLoad_RoutingEnvOverridesDefaults(t *testing.T) {
	root := moduleRoot(t)
	t.Chdir(root)

	t.Setenv("ROUTING_INBOX_SHARDS", "8")
	t.Setenv("ROUTING_LEASE_TTL", "20s")
	t.Setenv("ROUTING_LEASE_RENEW", "5s")
	t.Setenv("ROUTING_CONN_TTL", "90s")
	t.Setenv("ROUTING_NODE_ID", "test-node-a")
	// NATS_URL is required by Config.Validate; ensure Load succeeds
	// even when the local .env predates the NATS integration.
	t.Setenv("NATS_URL", "nats://localhost:4222")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Routing.InboxShards != 8 {
		t.Errorf("InboxShards=%d, want 8", cfg.Routing.InboxShards)
	}
	if cfg.Routing.LeaseTTL != 20*time.Second {
		t.Errorf("LeaseTTL=%v, want 20s", cfg.Routing.LeaseTTL)
	}
	if cfg.Routing.ConnTTL != 90*time.Second {
		t.Errorf("ConnTTL=%v, want 90s", cfg.Routing.ConnTTL)
	}
	if cfg.Routing.NodeID != "test-node-a" {
		t.Errorf("NodeID=%q, want test-node-a", cfg.Routing.NodeID)
	}
	// Unset keys still come from DefaultRoutingConfig via setRoutingDefaults.
	d := DefaultRoutingConfig()
	if cfg.Routing.InboxQueueSize != d.InboxQueueSize {
		t.Errorf("InboxQueueSize=%d, want default %d", cfg.Routing.InboxQueueSize, d.InboxQueueSize)
	}
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found from test cwd")
		}
		dir = parent
	}
}
