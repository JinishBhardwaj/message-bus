package rabbitmq

import "errors"

// ErrNotConnected is returned by operations that require a live connection
// (Channel, and transitively Publish/Consume) when Connect has never been
// called, or when the connection has dropped and an automatic reconnect is
// currently in progress. Callers of this package's Publisher/Consumer never
// see this error directly for a transient drop-and-recover cycle — Publish
// and the Consume loop retry internally against it, bounded by the caller's
// ctx, per the Connection contract (bus/connection.go) that transient drops
// must never surface as a Publish/Consume error.
var ErrNotConnected = errors.New("rabbitmq: not connected")

// ErrClosed is returned by Channel (and transitively by Publish/Consume)
// once Close has been called on the owning Connection. Unlike
// ErrNotConnected, this is never retried internally: Close is a deliberate,
// permanent shutdown, and Publish/Consume MUST return promptly once it has
// happened (bus/connection.go: "Close... MUST return promptly").
var ErrClosed = errors.New("rabbitmq: connection closed")
