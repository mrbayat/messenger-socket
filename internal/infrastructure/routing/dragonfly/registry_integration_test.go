//go:build integration

// Integration tests for the Dragonfly-backed Registry. They run the SAME three
// fencing assertions as the pure race model (domain/routing) against REAL
// Dragonfly Lua, plus lookup+prune. Enable with:
//
//	ROUTING_TEST_DRAGONFLY_ADDR=127.0.0.1:6379 go test -race -tags=integration \
//	    ./internal/infrastructure/routing/dragonfly/
//
// Every test namespaces its keys with a unique prefix... in practice these use
// distinct user/socket ids per run; point at a throwaway Dragonfly/Redis.
package dragonfly

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"socket-gateway-service/internal/domain/routing"
	rediscache "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/config"
)

func newTestRegistry(t *testing.T) (*Registry, func()) {
	t.Helper()
	addr := os.Getenv("ROUTING_TEST_DRAGONFLY_ADDR")
	if addr == "" {
		t.Skip("set ROUTING_TEST_DRAGONFLY_ADDR to run integration tests")
	}
	// Prefer dedicated test password; fall back to REDIS_PASSWORD so local
	// Dragonfly matching .env works without a second secret.
	password := os.Getenv("ROUTING_TEST_DRAGONFLY_PASSWORD")
	if password == "" {
		password = os.Getenv("REDIS_PASSWORD")
	}
	ctx := context.Background()
	cache, cleanup, err := rediscache.New(ctx, config.RedisConfig{
		Addr:         addr,
		Password:     password,
		PoolSize:     8,
		MinIdleConns: 1,
	})
	if err != nil {
		t.Fatalf("connect dragonfly: %v", err)
	}
	return NewRegistry(cache), cleanup
}

func mkSession(t *testing.T, u, d, s, n string, e routing.Epoch) routing.Session {
	t.Helper()
	sess, err := routing.NewSession(routing.UserID(u), routing.DeviceID(d), routing.SocketID(s), routing.NodeID(n), e, time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return sess
}

const ttl = 60 * time.Second

// A. Cross-session reconnect: OLD-session cleanup must not remove NEW session.
func TestIntegration_Reconnect_DifferentSocket_NotClobbered(t *testing.T) {
	r, cleanup := newTestRegistry(t)
	defer cleanup()
	ctx := context.Background()
	u := unique("U")
	old := mkSession(t, u, "D", unique("Sold"), "A", 1)
	neu := mkSession(t, u, "D", unique("Snew"), "B", 1)

	if won, _ := r.Register(ctx, old, ttl); !won {
		t.Fatal("old register must win")
	}
	if won, _ := r.Register(ctx, neu, ttl); !won {
		t.Fatal("new register must win")
	}
	// Delayed cleanup of the old session.
	if _, err := r.Deregister(ctx, old); err != nil {
		t.Fatal(err)
	}
	got, err := r.LookupByUsers(ctx, []routing.UserID{routing.UserID(u)})
	if err != nil {
		t.Fatal(err)
	}
	if !containsSocket(got[routing.UserID(u)], neu.SocketID) {
		t.Fatal("NEW session was clobbered by OLD cleanup")
	}
	_, _ = r.Deregister(ctx, neu)
}

// B. Stale deregister must not remove a higher-epoch re-registration.
func TestIntegration_StaleDeregister_DoesNotRemoveHigherEpoch(t *testing.T) {
	r, cleanup := newTestRegistry(t)
	defer cleanup()
	ctx := context.Background()
	u := unique("U")
	sock := unique("S")
	s1 := mkSession(t, u, "D", sock, "A", 1)
	s2 := mkSession(t, u, "D", sock, "A", 2)
	if won, _ := r.Register(ctx, s1, ttl); !won {
		t.Fatal("register e1")
	}
	if won, _ := r.Register(ctx, s2, ttl); !won {
		t.Fatal("re-assert e2 must win (>=)")
	}
	removed, err := r.Deregister(ctx, s1) // stale epoch 1
	if err != nil {
		t.Fatal(err)
	}
	if removed {
		t.Fatal("stale epoch-1 deregister must NOT remove the epoch-2 session")
	}
	got, _ := r.LookupByUsers(ctx, []routing.UserID{routing.UserID(u)})
	if !containsSocket(got[routing.UserID(u)], routing.SocketID(sock)) {
		t.Fatal("epoch-2 session missing after stale deregister")
	}
	_, _ = r.Deregister(ctx, s2)
}

// C. Reap must not remove a re-asserted (higher-epoch) session.
func TestIntegration_Reap_DoesNotRemoveReasserted(t *testing.T) {
	r, cleanup := newTestRegistry(t)
	defer cleanup()
	ctx := context.Background()
	u := unique("U")
	sock := unique("S")
	dead := routing.NodeID("A")
	s1 := mkSession(t, u, "D", sock, string(dead), 1)
	if won, _ := r.Register(ctx, s1, ttl); !won {
		t.Fatal("register e1")
	}
	// Node "recovers" and re-asserts with a higher epoch on the SAME node.
	s2 := mkSession(t, u, "D", sock, string(dead), 2)
	if won, _ := r.Register(ctx, s2, ttl); !won {
		t.Fatal("re-assert e2")
	}
	// Reaper snapshotted memberEpoch=1; must NOT remove the epoch-2 session.
	reaped, err := r.Reap(ctx, s1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if reaped {
		t.Fatal("reap with memberEpoch=1 must NOT remove the re-asserted epoch-2 session")
	}
	got, _ := r.LookupByUsers(ctx, []routing.UserID{routing.UserID(u)})
	if !containsSocket(got[routing.UserID(u)], routing.SocketID(sock)) {
		t.Fatal("epoch-2 session missing after fenced reap")
	}
	_, _ = r.Deregister(ctx, s2)
}

// D. Lookup MANDATORY-prunes a dead index member (record expired via TTL).
func TestIntegration_LookupPrunesDeadMember(t *testing.T) {
	r, cleanup := newTestRegistry(t)
	defer cleanup()
	ctx := context.Background()
	u := unique("U")
	sock := unique("S")
	// Register with a 1s TTL, wait it out, then look up.
	s := mkSession(t, u, "D", sock, "A", 1)
	if won, _ := r.Register(ctx, s, 1*time.Second); !won {
		t.Fatal("register")
	}
	time.Sleep(1500 * time.Millisecond)
	got, err := r.LookupByUsers(ctx, []routing.UserID{routing.UserID(u)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got[routing.UserID(u)]) != 0 {
		t.Fatal("expired session must not resolve")
	}
	// The dead member must have been pruned: a second lookup with a fresh
	// registration returns exactly one live session.
	s2 := mkSession(t, u, "D", unique("S2"), "A", 1)
	_, _ = r.Register(ctx, s2, ttl)
	got, _ = r.LookupByUsers(ctx, []routing.UserID{routing.UserID(u)})
	if len(got[routing.UserID(u)]) != 1 {
		t.Fatalf("expected exactly 1 live session after prune, got %d", len(got[routing.UserID(u)]))
	}
	_, _ = r.Deregister(ctx, s2)
}

func containsSocket(sessions []routing.Session, id routing.SocketID) bool {
	for _, s := range sessions {
		if s.SocketID == id {
			return true
		}
	}
	return false
}

// unique produces a per-run-unique id so parallel/repeated runs don't collide.
func unique(prefix string) string {
	return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(uniqCounter())
}

var counter int

func uniqCounter() int { counter++; return counter }
