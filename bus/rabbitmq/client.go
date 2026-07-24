package rabbitmq

// New is the dependency-injection-friendly entry point into this adapter:
// config in, core bus interfaces out. It wires one *Connection and hands
// back a *Publisher and *Consumer built on top of it — three separate,
// single-responsibility types (SRP: connection lifecycle vs. publishing
// vs. consuming), never a single "god object" juggling all three
// concerns. All three returned values satisfy their respective bus
// interface (bus.Connection, bus.Publisher, bus.Consumer); callers should
// depend on those interfaces, not on *Connection/*Publisher/*Consumer
// directly, everywhere except the one place (this call) that constructs
// them.
//
// Connect must still be called on the returned *Connection before
// Publish/Consume will succeed — New only constructs values, it never
// performs I/O itself, so it never fails and returns no error.
//
// A config-driven provider registry/factory that can construct ANY
// provider (including this one) from a single generic config shape is a
// separate, later concern (see the project's factory task) and
// deliberately does not live in this package — this package only knows
// how to build itself.
func New(cfg Config) (*Connection, *Publisher, *Consumer) {
	conn := NewConnection(cfg)
	pub := NewPublisher(conn, cfg)
	con := NewConsumer(conn, cfg)
	return conn, pub, con
}
