package usercachebootstrap_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/usercachebootstrap"
	"socket-gateway-service/internal/domain/messaging"
)

type fakeCache struct {
	port.Cache
	present map[string]bool
}

func (c *fakeCache) Exists(_ context.Context, key string) (bool, error) {
	return c.present[key], nil
}

type published struct {
	topic, aggregateID string
	envelope           messaging.CachePopulateEnvelope
}

type fakePublisher struct {
	msgs []published
}

func (p *fakePublisher) Publish(_ context.Context, topic, aggregateID string, payload []byte) error {
	var env messaging.CachePopulateEnvelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return err
	}
	p.msgs = append(p.msgs, published{topic, aggregateID, env})
	return nil
}

type syncRunner struct{}

func (syncRunner) Run(fn func(ctx context.Context)) { fn(context.Background()) }

func byAction(msgs []published) map[string]published {
	out := make(map[string]published, len(msgs))
	for _, m := range msgs {
		out[m.envelope.Action] = m
	}
	return out
}

func TestBootstrap_AllMissing_PublishesAccountPrivacyAndNotification(t *testing.T) {
	pub := &fakePublisher{}
	svc := usercachebootstrap.NewService(&fakeCache{}, pub, syncRunner{})

	svc.Bootstrap(context.Background(), "u1")

	got := byAction(pub.msgs)
	for _, action := range []string{
		messaging.ActionPopulateAccountPrivacyCache,
		messaging.ActionPopulateAccountNotificationCache,
	} {
		m, ok := got[action]
		require.Truef(t, ok, "no populate request for %s", action)
		assert.Equal(t, messaging.TopicUserAccountPopulate, m.topic)
		assert.Equal(t, "u1", m.aggregateID)
		assert.Equal(t, "u1", m.envelope.Data.UserID)
		assert.NotEmpty(t, m.envelope.ID)
	}
	assert.Equal(t, "user-account-populate", messaging.TopicUserAccountPopulate)
	assert.Equal(t, "populate-account-privacy-cache", messaging.ActionPopulateAccountPrivacyCache)
	assert.Equal(t, "populate-account-notification-cache", messaging.ActionPopulateAccountNotificationCache)
}

func TestBootstrap_AccountCachesPresent_NoAccountPopulate(t *testing.T) {
	pub := &fakePublisher{}
	cache := &fakeCache{present: map[string]bool{
		keys.AccountPrivacy("u1"):      true,
		keys.AccountNotification("u1"): true,
	}}
	svc := usercachebootstrap.NewService(cache, pub, syncRunner{})

	svc.Bootstrap(context.Background(), "u1")

	for _, m := range pub.msgs {
		assert.NotEqual(t, messaging.TopicUserAccountPopulate, m.topic)
	}
}

func TestBootstrap_OnlyPrivacyMissing_PublishesOnlyPrivacy(t *testing.T) {
	pub := &fakePublisher{}
	cache := &fakeCache{present: map[string]bool{
		keys.AccountNotification("u1"): true,
	}}
	svc := usercachebootstrap.NewService(cache, pub, syncRunner{})

	svc.Bootstrap(context.Background(), "u1")

	got := byAction(pub.msgs)
	assert.Contains(t, got, messaging.ActionPopulateAccountPrivacyCache)
	assert.NotContains(t, got, messaging.ActionPopulateAccountNotificationCache)
}

func TestBootstrap_EmptyUserID_NoIO(t *testing.T) {
	pub := &fakePublisher{}
	svc := usercachebootstrap.NewService(&fakeCache{}, pub, syncRunner{})

	svc.Bootstrap(context.Background(), "")

	assert.Empty(t, pub.msgs)
}
