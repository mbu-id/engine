package rabbitmq

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/mbu-id/engine/common"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type event struct {
	ID string `json:"id"`
}

type received struct {
	event     event
	actor     common.Actor
	known     bool
	requestID string
}

// testClient needs a disposable RabbitMQ in ENGINE_TEST_RABBITMQ_URL.
func testClient(t *testing.T) *Client {
	t.Helper()
	t.Parallel()
	url := os.Getenv("ENGINE_TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("ENGINE_TEST_RABBITMQ_URL is not set")
	}
	c, err := NewClient(&Config{
		Datasource: url, Exchange: fmt.Sprintf("engine-test-%d", time.Now().UnixNano()), ExchangeType: "topic", Durable: true,
	}, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.conn.Close(); c.cancel() })
	return c
}

func waitForQueue(t *testing.T, c *Client, queue string) {
	t.Helper()
	require.Eventually(t, func() bool {
		ch, err := c.conn.Channel()
		if err != nil {
			return false
		}
		defer ch.Close()
		q, err := ch.QueueInspect(queue)
		return err == nil && q.Consumers > 0
	}, 10*time.Second, 50*time.Millisecond)
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		require.Fail(t, "no message")
		panic("unreachable")
	}
}

func userSession(id string) context.Context {
	ctx := context.WithValue(context.Background(), common.ContextRequestIDKey, "req-"+id)
	return context.WithValue(ctx, common.ContextUserKey, &common.SessionClaims{UserID: id, DisplayName: "User " + id})
}

func TestConsumerActsAsSystemAndKeepsTheUserAsOrigin(t *testing.T) {
	c := testClient(t)
	got := make(chan received, 10)
	queue := c.exchange + ".q"
	require.NoError(t, c.Subscribe(queue, "order.created", func(ctx context.Context, e event, d amqp.Delivery) error {
		a, ok := common.ActorFromContext(ctx)
		got <- received{e, a, ok, common.GetContextRequestID(ctx)}
		return d.Ack(false)
	}))
	waitForQueue(t, c, queue)

	for _, id := range []string{"u1", "u2"} {
		require.NoError(t, c.Publish(userSession(id), "order.created", event{ID: id}))
		r := receive(t, got)
		assert.Equal(t, id, r.event.ID)
		assert.Equal(t, common.Actor{
			Type: common.ActorSystem, ID: queue, Name: queue, Source: "consumer:" + queue,
			RequestID: "req-" + id, OriginID: id, OriginName: "User " + id,
		}, r.actor)
		assert.Equal(t, "req-"+id, r.requestID)
	}

	// A publisher on the old version sends the request id at most.
	require.NoError(t, c.channel.Publish(c.exchange, "order.created", false, false, amqp.Publishing{
		Body: []byte(`{"id":"old"}`), Headers: amqp.Table{"request_id": "req-old"},
	}))
	r := receive(t, got)
	assert.Equal(t, common.Actor{Type: common.ActorSystem, ID: queue, Name: queue, Source: "consumer:" + queue, RequestID: "req-old"}, r.actor)

	require.NoError(t, c.channel.Publish(c.exchange, "order.created", false, false, amqp.Publishing{Body: []byte(`{"id":"bare"}`)}))
	r = receive(t, got)
	assert.True(t, r.known)
	assert.Empty(t, r.actor.OriginID)
}

func TestHandlerWithoutContextStillWorks(t *testing.T) {
	c := testClient(t)
	got := make(chan string, 2)
	headers := make(chan amqp.Table, 2)
	require.NoError(t, c.Subscribe(c.exchange+".value", "a.b", func(e event, d amqp.Delivery) error {
		got <- e.ID
		headers <- d.Headers
		return d.Ack(false)
	}))
	require.NoError(t, c.Subscribe(c.exchange+".pointer", "a.b", func(e *event, d amqp.Delivery) error {
		got <- e.ID
		headers <- d.Headers
		return d.Ack(false)
	}))
	waitForQueue(t, c, c.exchange+".value")
	waitForQueue(t, c, c.exchange+".pointer")

	require.NoError(t, c.Publish(userSession("u1"), "a.b", event{ID: "1"}))
	for range 2 {
		assert.Equal(t, "1", receive(t, got))
		assert.Equal(t, "req-u1", receive(t, headers)["request_id"])
	}
}

func TestPublishWithoutActorSendsNoActorHeader(t *testing.T) {
	c := testClient(t)
	headers := make(chan amqp.Table, 1)
	require.NoError(t, c.Subscribe(c.exchange+".q", "a.b", func(_ event, d amqp.Delivery) error {
		headers <- d.Headers
		return d.Ack(false)
	}))
	waitForQueue(t, c, c.exchange+".q")
	require.NoError(t, c.Publish(context.Background(), "a.b", event{}))
	assert.Empty(t, receive(t, headers))
}
