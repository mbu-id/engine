package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/mbu-id/engine/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestActorSourceIsTheRouteTemplate(t *testing.T) {
	t.Setenv("JWT_SECRET", "test")
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, &common.SessionClaims{UserID: "u1"}).SignedString([]byte("test"))
	require.NoError(t, err)

	var got common.Actor
	srv := NewServer(&Config{}, zap.NewNop(), func(s *RestServer) {
		s.PUT("/items/{id}", func(c *Context) error {
			got, _ = common.ActorFromContext(c) // the engine's Context itself is used as a context
			return nil
		}, s.Restricted())
	})
	r := httptest.NewRequest(http.MethodPut, "/items/42?token="+token, nil)
	srv.Router.ServeHTTP(httptest.NewRecorder(), r)

	assert.Equal(t, "u1", got.ID)
	assert.Equal(t, "PUT /items/{id}", got.Source)
	assert.NotEmpty(t, got.RequestID)
}
