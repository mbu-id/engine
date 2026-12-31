package common

import (
	"context"
	"encoding/json"
)

// ActorType says who performed an action. The values are the actor_type values
// of the activity_log contract.
type ActorType string

const (
	ActorUser        ActorType = "user"        // a logged-in person
	ActorIntegration ActorType = "integration" // another system, for example an API key
	ActorSystem      ActorType = "system"      // a job, consumer, migration or script
)

// Actor is the identity recorded with every data change. It is comparable, and
// it never holds a token or a password.
type Actor struct {
	Type      ActorType `json:"type"`
	ID        string    `json:"id"`
	Name      string    `json:"name,omitempty"`
	Role      string    `json:"role,omitempty"`
	Source    string    `json:"source,omitempty"`     // route, job, command or consumer
	RequestID string    `json:"request_id,omitempty"` // joins every row caused by one request

	// OriginID and OriginName are the user whose action led to this one. They are
	// set only when a consumer acts because of that user's message; the actor
	// itself is then the consumer, not the user.
	OriginID   string `json:"origin_id,omitempty"`
	OriginName string `json:"origin_name,omitempty"`
}

const (
	contextActorKey  ContextKey = "actor"
	contextSourceKey ContextKey = "source"
)

// SystemActor identifies a job, command or script by its name.
func SystemActor(name string) Actor {
	return Actor{Type: ActorSystem, ID: name, Name: name, Source: name}
}

// IntegrationActor identifies another system by its name. Source is left to the
// route that received the call.
func IntegrationActor(name string) Actor {
	return Actor{Type: ActorIntegration, ID: name, Name: name}
}

// ConsumerActor is the actor of a message consumer. The user who caused the
// message is kept as the origin, so the consumer's changes are never counted as
// done by that user directly.
func ConsumerActor(queue string, publisher Actor) Actor {
	a := Actor{
		Type: ActorSystem, ID: queue, Name: queue, Source: "consumer:" + queue,
		RequestID: publisher.RequestID, OriginID: publisher.OriginID, OriginName: publisher.OriginName,
	}
	if publisher.Type == ActorUser {
		a.OriginID, a.OriginName = publisher.ID, publisher.Name
	}
	return a
}

// WithActor sets the actor explicitly. It wins over the session in ctx, also
// when it is empty: an empty Actor means "no known actor", not "use the session".
func WithActor(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, contextActorKey, a)
}

// WithSource sets the source used by actors that do not name one themselves.
func WithSource(ctx context.Context, source string) context.Context {
	return context.WithValue(ctx, contextSourceKey, source)
}

// ActorFromContext returns the explicit actor, or else the user of the session.
// It returns false when neither is known, and never guesses.
func ActorFromContext(ctx context.Context) (Actor, bool) {
	if ctx == nil {
		return Actor{}, false
	}

	a, explicit := ctx.Value(contextActorKey).(Actor)
	if !explicit {
		a = sessionActor(ctx)
	}
	if !a.valid() {
		return Actor{}, false
	}

	if a.ID == "" {
		a.ID = a.Name
	}
	if a.Name == "" {
		a.Name = a.ID
	}
	if a.Source == "" {
		a.Source, _ = ctx.Value(contextSourceKey).(string)
	}
	if a.RequestID == "" {
		a.RequestID = GetContextRequestID(ctx)
	}
	return a, true
}

func (a Actor) valid() bool {
	switch a.Type {
	case ActorUser, ActorIntegration, ActorSystem:
		return a.ID != "" || a.Name != ""
	}
	return false
}

func sessionActor(ctx context.Context) Actor {
	var s *SessionClaims
	if h, ok := ctx.Value(ContextUserKey).(interface{ GetBase() *SessionClaims }); ok {
		s = h.GetBase()
	} else {
		s, _ = getSession(ctx)
	}
	if s == nil {
		return Actor{}
	}

	a := Actor{Type: ActorUser, ID: s.UserID, Name: s.DisplayName, Role: s.RoleName}
	if a.ID == "" {
		a.ID = s.Subject
	}
	if a.ID == "" {
		return Actor{} // a name alone does not identify a user
	}
	if a.Name == "" {
		a.Name = s.Username
	}
	if a.Role == "" {
		a.Role = s.RoleID
	}
	return a
}

// EncodeActor returns the form used in gRPC metadata and message headers.
func EncodeActor(a Actor) string {
	b, _ := json.Marshal(a) // strings only, cannot fail
	return string(b)
}

// DecodeActor reads EncodeActor's form. It returns false for anything that does
// not identify an actor.
func DecodeActor(s string) (Actor, bool) {
	var a Actor
	if err := json.Unmarshal([]byte(s), &a); err != nil || !a.valid() {
		return Actor{}, false
	}
	return a, true
}
