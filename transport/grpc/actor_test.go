package grpc

import (
	"context"
	"database/sql"
	"net"
	"os"
	"testing"

	"github.com/mbu-id/engine/common"
	"github.com/mbu-id/engine/ds/postgres"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun/driver/pgdriver"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

type fakeService struct {
	health.UnimplementedHealthServer
	check func(context.Context)
}

func (s *fakeService) Check(ctx context.Context, _ *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	s.check(ctx)
	return &health.HealthCheckResponse{}, nil
}

// serve starts a service and returns a client for it. "Old" sides run without
// this version's interceptors.
func serve(t *testing.T, oldServer, oldClient bool, check func(context.Context)) health.HealthClient {
	t.Helper()
	var so []grpc.ServerOption
	if !oldServer {
		so = append(so, grpc.UnaryInterceptor(NewZapServerLogger(zap.NewNop())))
	}
	co := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if !oldClient {
		co = append(co, grpc.WithUnaryInterceptor(NewZapClientLogger(zap.NewNop())))
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(so...)
	health.RegisterHealthServer(srv, &fakeService{check: check})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), co...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return health.NewHealthClient(conn)
}

func call(t *testing.T, c health.HealthClient, ctx context.Context) {
	t.Helper()
	_, err := c.Check(ctx, &health.HealthCheckRequest{})
	require.NoError(t, err)
}

func userSession(id string) context.Context {
	ctx := context.WithValue(context.Background(), common.ContextRequestIDKey, "req-"+id)
	ctx = context.WithValue(ctx, common.ContextUserKey, &common.SessionClaims{UserID: id, DisplayName: "Zoë " + id, RoleID: "role"})
	return common.WithSource(ctx, "POST /orders")
}

func TestActorReachesEveryServiceInTheChain(t *testing.T) {
	var inB, inC common.Actor
	var requestID string
	c := serve(t, false, false, func(ctx context.Context) {
		inC, _ = common.ActorFromContext(ctx)
		requestID = common.GetContextRequestID(ctx)
	})
	b := serve(t, false, false, func(ctx context.Context) {
		inB, _ = common.ActorFromContext(ctx)
		call(t, c, ctx)
	})

	call(t, b, userSession("u1"))

	want := common.Actor{Type: common.ActorUser, ID: "u1", Name: "Zoë u1", Role: "role", Source: "POST /orders", RequestID: "req-u1"}
	assert.Equal(t, want, inB)
	assert.Equal(t, want, inC)
	assert.Equal(t, "req-u1", requestID)
}

func TestActorWithoutSourceUsesTheMethod(t *testing.T) {
	var got common.Actor
	b := serve(t, false, false, func(ctx context.Context) { got, _ = common.ActorFromContext(ctx) })
	call(t, b, context.WithValue(context.Background(), common.ContextUserKey, &common.SessionClaims{UserID: "u1"}))
	assert.Equal(t, "/grpc.health.v1.Health/Check", got.Source)
}

func TestClientKeepsOtherMetadata(t *testing.T) {
	var got metadata.MD
	b := serve(t, false, false, func(ctx context.Context) { got, _ = metadata.FromIncomingContext(ctx) })
	call(t, b, metadata.AppendToOutgoingContext(userSession("u1"), "x-tenant", "t1", "request_id", "stale"))
	assert.Equal(t, []string{"t1"}, got.Get("x-tenant"))
	assert.Equal(t, []string{"req-u1"}, got.Get("request_id"))
}

func TestStaleActorMetadataIsNotSent(t *testing.T) {
	stale := common.EncodeActor(common.Actor{Type: common.ActorUser, ID: "previous"})
	var got common.Actor
	var known bool
	b := serve(t, false, false, func(ctx context.Context) { got, known = common.ActorFromContext(ctx) })

	call(t, b, metadata.AppendToOutgoingContext(userSession("u1"), actorMetadataKey, stale))
	assert.Equal(t, "u1", got.ID)

	call(t, b, metadata.AppendToOutgoingContext(context.Background(), actorMetadataKey, stale))
	assert.False(t, known)
}

func TestServicesOnTheOldVersionStillWork(t *testing.T) {
	var known bool
	var requestID string
	b := serve(t, false, true, func(ctx context.Context) {
		_, known = common.ActorFromContext(ctx)
		requestID = common.GetContextRequestID(ctx)
	})
	call(t, b, metadata.AppendToOutgoingContext(userSession("u1"), "request_id", "req-old"))
	assert.False(t, known, "an old caller does not say who the user is")
	assert.Equal(t, "req-old", requestID)

	called := false
	old := serve(t, true, false, func(context.Context) { called = true })
	call(t, old, userSession("u1"))
	assert.True(t, called)
}

func TestInvalidActorMetadataIsIgnored(t *testing.T) {
	known := true
	b := serve(t, false, true, func(ctx context.Context) { _, known = common.ActorFromContext(ctx) })
	call(t, b, metadata.AppendToOutgoingContext(context.Background(), actorMetadataKey, "{broken"))
	assert.False(t, known)
}

// Service A calls service B: the write made by B must carry A's user.
func TestDatabaseInServiceBSeesUserOfServiceA(t *testing.T) {
	dsn := os.Getenv("ENGINE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ENGINE_TEST_POSTGRES_DSN is not set")
	}
	db := sql.OpenDB(postgres.Wrap(pgdriver.NewConnector(pgdriver.WithDSN(dsn))))
	defer db.Close()
	db.SetMaxOpenConns(1)

	var got string
	b := serve(t, false, false, func(ctx context.Context) {
		assert.NoError(t, db.QueryRowContext(ctx, "SELECT current_setting('activity.actor_id', true)").Scan(&got))
	})
	for _, id := range []string{"u1", "u2"} {
		call(t, b, userSession(id))
		assert.Equal(t, id, got)
	}
	call(t, b, context.Background())
	assert.Empty(t, got)
}
