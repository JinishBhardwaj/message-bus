package bus

import "context"

// Connection represents the lifecycle of a bus connection: establishing it,
// tearing it down, and (internally, invisibly to callers) recovering from a
// dropped connection. It is deliberately its own interface, separate from
// Publisher and Consumer (SRP): connecting/closing is an orthogonal concern
// from publishing or consuming, and a caller that only holds a Publisher or
// only a Consumer reference must never be forced to also manage connection
// lifecycle directly.
//
// Callers of this package interact with Publisher and Consumer only; they
// never see a provider's raw connection type (e.g. *amqp.Connection). A
// concrete adapter (e.g. bus/rabbitmq) typically implements Connection,
// Publisher, and Consumer on one underlying client type, composing them,
// but nothing in this package requires that — an adapter could equally
// return three separate values.
//
// Reconnect-on-drop is entirely the implementing adapter's responsibility
// and MUST be transparent to Publisher/Consumer callers: a transient
// connection drop, followed by a successful automatic reconnect, MUST NOT
// surface as a Publish/Consume error. Only a connection failure the
// adapter cannot recover from on its own (e.g. Connect was never called,
// credentials are permanently invalid, or the adapter has exhausted its own
// reconnect policy) is allowed to surface as an error from Publish, from
// Consume, or from Close.
type Connection interface {
	// Connect establishes the underlying connection to the provider. It is
	// safe to call again after Close to re-establish a fresh connection.
	// Calling Connect on an already-connected Connection is a no-op that
	// returns nil.
	Connect(ctx context.Context) error

	// Close gracefully shuts down the connection and releases all
	// resources associated with it (including stopping any in-flight
	// Consume loops, which MUST return promptly once Close has been
	// called). Close is idempotent: calling it multiple times, or calling
	// it when never successfully Connected, MUST NOT return an error.
	Close(ctx context.Context) error
}
