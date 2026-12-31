package common

import (
	"context"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type embeddedClaims struct {
	SessionClaims
	Warehouse string
}

type baseClaims struct{ inner *SessionClaims }

func (b *baseClaims) GetBase() *SessionClaims { return b.inner }

func withSession(s any) context.Context {
	ctx := context.WithValue(context.Background(), ContextRequestIDKey, "req-1")
	return WithSource(context.WithValue(ctx, ContextUserKey, s), "POST /items/{id}")
}

func TestActorFromSessionClaims(t *testing.T) {
	claims := SessionClaims{UserID: "u1", DisplayName: "User One", RoleID: "r1", RoleName: "Manager"}
	want := Actor{Type: ActorUser, ID: "u1", Name: "User One", Role: "Manager", Source: "POST /items/{id}", RequestID: "req-1"}

	for name, session := range map[string]any{
		"plain":    &claims,
		"embedded": &embeddedClaims{SessionClaims: claims},
		"GetBase":  &baseClaims{inner: &claims},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := ActorFromContext(withSession(session))
			require.True(t, ok)
			assert.Equal(t, want, got)
		})
	}
}

func TestActorFromSessionFallbacks(t *testing.T) {
	got, ok := ActorFromContext(withSession(&SessionClaims{
		Username: "one", RoleID: "r1", RegisteredClaims: jwt.RegisteredClaims{Subject: "sub1"},
	}))
	require.True(t, ok)
	assert.Equal(t, "sub1", got.ID)
	assert.Equal(t, "one", got.Name)
	assert.Equal(t, "r1", got.Role, "tokens issued before role_name existed still carry the role id")
}

func TestNoActorIsNeverInvented(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"nil":                nil,
		"empty":              context.Background(),
		"source only":        WithSource(context.Background(), "POST /login"),
		"session without id": withSession(&SessionClaims{DisplayName: "Nobody"}),
		"nil session":        withSession((*SessionClaims)(nil)),
		"nil embedded":       withSession((*embeddedClaims)(nil)),
		"nil base":           withSession(&baseClaims{}),
		"unknown type":       WithActor(context.Background(), Actor{Type: "robot", ID: "x"}),
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := ActorFromContext(ctx)
			assert.False(t, ok)
		})
	}
}

func TestExplicitActorWinsOverSession(t *testing.T) {
	ctx := withSession(&SessionClaims{UserID: "u1"})

	got, ok := ActorFromContext(WithActor(ctx, SystemActor("nightly-job")))
	require.True(t, ok)
	assert.Equal(t, Actor{Type: ActorSystem, ID: "nightly-job", Name: "nightly-job", Source: "nightly-job", RequestID: "req-1"}, got)

	got, ok = ActorFromContext(WithActor(ctx, IntegrationActor("partner")))
	require.True(t, ok)
	assert.Equal(t, ActorIntegration, got.Type)
	assert.Equal(t, "POST /items/{id}", got.Source)

	_, ok = ActorFromContext(WithActor(ctx, Actor{}))
	assert.False(t, ok, "an explicit empty actor must not fall back to the session")
}

func TestActorEncodingRoundTrip(t *testing.T) {
	want := Actor{Type: ActorUser, ID: "u1", Name: "Zoë \"Z\" 李", Role: "r", Source: "s", RequestID: "q", OriginID: "o", OriginName: "O"}
	got, ok := DecodeActor(EncodeActor(want))
	require.True(t, ok)
	assert.Equal(t, want, got)

	for _, bad := range []string{"", "x", "{}", `{"type":"robot","id":"1"}`, `{"type":"user"}`} {
		_, ok := DecodeActor(bad)
		assert.False(t, ok, bad)
	}
}

func TestConsumerActorKeepsOriginSeparate(t *testing.T) {
	user := Actor{Type: ActorUser, ID: "u1", Name: "User One", Role: "Manager", Source: "POST /x", RequestID: "req-1"}

	first := ConsumerActor("service-b.x.created", user)
	assert.Equal(t, Actor{
		Type: ActorSystem, ID: "service-b.x.created", Name: "service-b.x.created", Source: "consumer:service-b.x.created",
		RequestID: "req-1", OriginID: "u1", OriginName: "User One",
	}, first)

	second := ConsumerActor("service-c.y.created", first)
	assert.Equal(t, "u1", second.OriginID, "a chain of consumers keeps the first user")

	job := ConsumerActor("q", SystemActor("job"))
	assert.Empty(t, job.OriginID, "a job is not a user")
}
