package rabbitmq

import (
	"context"
	"reflect"

	"github.com/mbu-id/engine/common"
	amqp "github.com/rabbitmq/amqp091-go"
)

// actorHeader carries the publisher's actor. Consumers on an older version
// ignore it.
const actorHeader = "actor"

func takesContext(handler reflect.Type) bool {
	return handler.NumIn() == 3 && handler.In(0) == reflect.TypeFor[context.Context]()
}

// deliveryContext is not tied to the client's lifetime, so closing the client
// does not cancel a handler halfway through its work.
func deliveryContext(queue string, d amqp.Delivery) context.Context {
	requestID, _ := d.Headers[string(common.ContextRequestIDKey)].(string)
	encoded, _ := d.Headers[actorHeader].(string)
	publisher, _ := common.DecodeActor(encoded)

	ctx := context.WithValue(context.Background(), common.ContextRequestIDKey, requestID)
	return common.WithActor(ctx, common.ConsumerActor(queue, publisher))
}
