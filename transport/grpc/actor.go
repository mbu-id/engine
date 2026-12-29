package grpc

import (
	"context"

	"github.com/mbu-id/engine/common"
	"google.golang.org/grpc/metadata"
)

// actorMetadataKey carries the caller's actor. gRPC encodes "-bin" values, so
// names may contain any character. Servers on an older version ignore the key.
//
// The value is trusted as sent: like the rest of this transport, it relies on
// the service network being closed to outsiders.
const actorMetadataKey = "actor-bin"

// outgoingContext adds the request ID and actor of ctx to its outgoing metadata
// and keeps the other keys. An actor already in the metadata is never forwarded,
// because it may belong to someone else.
func outgoingContext(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx) // a copy
	if !ok {
		md = metadata.MD{}
	}

	if id := common.GetContextRequestID(ctx); id != "" {
		md.Set(string(common.ContextRequestIDKey), id)
	}
	md.Delete(actorMetadataKey)
	if actor, ok := common.ActorFromContext(ctx); ok {
		md.Set(actorMetadataKey, common.EncodeActor(actor))
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// incomingActor returns ctx with the caller's actor. A caller that does not send
// one, such as a service on an older version, leaves it unknown.
func incomingActor(ctx context.Context, method string) context.Context {
	ctx = common.WithSource(ctx, method)

	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(actorMetadataKey)
	if len(values) != 1 {
		return ctx
	}
	actor, ok := common.DecodeActor(values[0])
	if !ok {
		return ctx
	}
	return common.WithActor(ctx, actor)
}
