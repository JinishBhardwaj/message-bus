// Package factory is the single, generic, config-driven entry point for
// constructing a bus.Connection / bus.Publisher / bus.Consumer triple from a
// small, provider-agnostic ProviderConfig, without the caller ever naming a
// concrete provider type (DIP): callers depend on this package and on
// bus.Connection/bus.Publisher/bus.Consumer, never on *rabbitmq.Connection or
// any other adapter's concrete type.
//
// # Open/Closed: how a second provider gets added
//
// This package knows exactly one thing about "which providers exist": the
// contents of a Registry's builders map, populated entirely by calls to
// Register/Registry.Register. There is deliberately no switch statement or
// if/else chain over provider name anywhere in this file, and this file
// never imports a provider adapter package (e.g.
// github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq) -- doing so
// would also create an import cycle, since every provider adapter imports
// this package to register itself, never the other way around.
//
// Concretely, this means: adding a second provider (e.g. "kafka") requires
// writing exactly one new adapter package that calls factory.Register from
// its own init() (see bus/rabbitmq/register.go for the pattern to mirror,
// and its doc comment for the config-key convention new providers should
// follow) or from an explicit composition-root registration call. That is
// the ENTIRE change. Nothing in factory.go, Registry, ProviderConfig, or
// anywhere in bus core (the bus package itself) is ever edited to
// accommodate a new provider -- this is what makes the registry pattern
// Open/Closed (OCP) with respect to new providers.
//
// # Registration mechanism: self-registering init() vs. explicit call
//
// Register accepts either style, and Registry.Register is what actually
// backs both:
//
//   - Self-registering init() (used by bus/rabbitmq/register.go, and the
//     RECOMMENDED default for any new provider adapter in this repository):
//     the provider package itself calls factory.Register(name, builder) in
//     an init() function. A caller then only needs to import that provider
//     package (even with a blank import, `_ "path/to/provider"`, since only
//     its side effect is wanted) for factory.New to be able to resolve that
//     provider's name. This mirrors the same pattern used by
//     database/sql drivers and image/* format decoders in the standard
//     library, and keeps every "does provider X exist" decision entirely
//     out of this package and out of any composition root's business logic
//     -- the mere presence of an import is the registration.
//
//   - Explicit registration call from a composition root: a main package
//     (or any other single place that is allowed to know about concrete
//     provider types) calls factory.Register(name, builder) itself,
//     typically passing a small closure that adapts a provider's own
//     constructor (e.g. rabbitmq.New) to the Builder signature. This is
//     useful when a caller wants tighter control over exactly which
//     providers are linked into a given binary, or wants to register a
//     provider package that was not written to self-register.
//
// Both styles call the same Registry.Register method and are otherwise
// completely equivalent from factory.New's point of view.
package factory

import (
	"fmt"
	"sync"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// ProviderConfig is the provider-agnostic configuration envelope passed to
// New (or Registry.New): a provider name plus that provider's own,
// opaque-to-this-package configuration. This is the one shape every caller
// of this package needs to know, regardless of which provider they select.
//
// # Cross-language convention (for a Python/other-language binding to mirror)
//
// The MENTAL MODEL this type embodies -- not its Go field names or types --
// is the convention every language binding of this bus should follow so
// that a single config document (e.g. a JSON/YAML/env-derived config file)
// means the same thing no matter which language's process reads it:
//
//  1. There is exactly one small, stable, lowercase string that names which
//     provider to use (this package's "rabbitmq", set on the Provider
//     field below). The same string names the same provider in every
//     language binding -- e.g. Go's bus/rabbitmq and a hypothetical
//     Python aio-pika adapter must both register under "rabbitmq", not
//     "RabbitMQ", "rabbit_mq", or some other spelling.
//  2. Everything else -- every provider-specific setting (broker URL,
//     timeouts, credentials, ...) -- is passed as a second, opaque value
//     (this package's Options field below: a map[string]any) that the
//     generic factory/registry NEVER inspects, types, or validates itself.
//     Only the code registered under that provider name interprets it.
//  3. Within that opaque value, keys are lowercase snake_case strings and
//     values are plain data (string, bool, number, or nested
//     map/list) -- i.e. exactly what parsing a JSON or YAML document
//     produces with no provider-specific decoding step, so the same
//     parsed config document can be handed to either language's factory
//     unchanged. See bus/rabbitmq/register.go's doc comment for the exact
//     key set the "rabbitmq" provider recognizes in Go; a Python binding
//     should recognize the identical keys with the identical meaning for
//     the identical provider name.
//
// A Python binding does NOT need to mirror ProviderConfig as a Go struct,
// a map[string]any, or any particular type -- only this three-part mental
// model (provider name string; opaque provider-specific config; snake_case
// keys with plain-data values within it).
type ProviderConfig struct {
	// Provider is the registry key selecting which registered Builder
	// constructs the returned triple. Must exactly match a name
	// previously passed to Register (case-sensitive, no normalization
	// performed by this package). The RabbitMQ adapter in this repository
	// registers itself under "rabbitmq" (rabbitmq.ProviderName); see
	// bus/rabbitmq/register.go.
	Provider string

	// Options is Provider's own configuration, passed through by this
	// package entirely opaquely -- New never reads, types, or validates
	// any key inside it; only the Builder registered under Provider does.
	// A nil Options is valid and is passed to the Builder unchanged (a
	// provider that requires configuration MUST return a clear error from
	// its Builder in that case, not panic). See the doc comment on
	// ProviderConfig above for the key-naming convention every provider
	// should follow.
	Options map[string]any
}

// Builder is the constructor signature every provider adapter registers via
// Register (or Registry.Register). It receives the opaque
// ProviderConfig.Options map for one New/Registry.New call and must return
// a working bus.Connection, bus.Publisher, and bus.Consumer triple -- ready
// for the caller to call Connect on, mirroring every adapter's own
// hand-written constructor (e.g. rabbitmq.New) -- or a non-nil error if
// options could not be interpreted. A Builder MUST NOT itself perform I/O
// (dialing, connecting): exactly like rabbitmq.New, it only constructs
// values; the caller remains responsible for calling Connect.
type Builder func(options map[string]any) (bus.Connection, bus.Publisher, bus.Consumer, error)

// UnknownProviderError is returned by New / Registry.New when
// ProviderConfig.Provider names no Builder ever registered. Callers MUST be
// able to rely on receiving this error type (never a panic) for an unknown
// provider name -- see IsUnknownProvider.
type UnknownProviderError struct {
	// Provider is the unrecognized provider name that was looked up.
	Provider string
}

func (e *UnknownProviderError) Error() string {
	return fmt.Sprintf(
		"bus/factory: unknown provider %q (is its adapter package imported, e.g. via a blank import, so its init() self-registration ran?)",
		e.Provider,
	)
}

// IsUnknownProvider reports whether err is (or wraps) an *UnknownProviderError,
// and if so returns the unrecognized provider name.
func IsUnknownProvider(err error) (provider string, ok bool) {
	type unwrapper interface{ Unwrap() error }
	for err != nil {
		if upe, ok := err.(*UnknownProviderError); ok {
			return upe.Provider, true
		}
		u, ok := err.(unwrapper)
		if !ok {
			break
		}
		err = u.Unwrap()
	}
	return "", false
}

// Registry is a provider-name -> Builder lookup table. It is the ONE place
// in this package allowed to know that any particular provider name exists
// -- and even here, it knows only whatever names have been Register-ed at
// runtime, never a fixed, hardcoded list. See the package doc comment above
// for the full Open/Closed argument. Registry's exported surface (New)
// returns only bus.Connection / bus.Publisher / bus.Consumer: no concrete
// provider type, and no provider-specific package import, ever appears in
// this file.
//
// A Registry is safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	builders map[string]Builder
}

// NewRegistry returns an empty Registry with no providers registered.
// Most callers do not need this directly -- see Default, Register, and New
// below for the common case of one shared, process-wide registry that
// provider packages self-register into.
func NewRegistry() *Registry {
	return &Registry{builders: make(map[string]Builder)}
}

// Register adds builder under provider, so that a subsequent call to
// r.New with that Provider name resolves to it. Register is safe to call
// from an init() function (the recommended, self-registering pattern -- see
// bus/rabbitmq/register.go) or explicitly from a composition-root package.
//
// Registering the same provider name twice replaces the previous
// registration rather than erroring -- this is deliberately permissive so
// that a test, or a composition root that wants to override a provider's
// default wiring, can substitute a different Builder for a given name
// without needing a separate mechanism.
func (r *Registry) Register(provider string, builder Builder) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.builders[provider] = builder
}

// New resolves cfg.Provider against every Builder previously registered on
// r via Register and, if found, invokes it with cfg.Options, returning
// exactly what that Builder returns. If cfg.Provider names no registered
// Builder, New returns a non-nil *UnknownProviderError (never a panic) and
// nil for the other three return values.
func (r *Registry) New(cfg ProviderConfig) (bus.Connection, bus.Publisher, bus.Consumer, error) {
	r.mu.RLock()
	builder, ok := r.builders[cfg.Provider]
	r.mu.RUnlock()
	if !ok {
		return nil, nil, nil, &UnknownProviderError{Provider: cfg.Provider}
	}
	return builder(cfg.Options)
}

// Default is the process-wide Registry that provider adapter packages
// self-register into via their own init() functions (see
// bus/rabbitmq/register.go), and that the package-level Register and New
// functions below operate on. A single shared Default -- rather than
// requiring every caller to construct and thread through its own *Registry
// -- mirrors the same "blank-import a driver package, then call a
// package-level function" pattern used by database/sql and image/*: a
// caller need only import the provider package(s) it wants linked into its
// binary (even with a blank import, since only the init() side effect
// matters) and then call factory.New.
//
// Callers that want isolation from other packages' registrations
// (typically only tests) should construct their own Registry via
// NewRegistry instead of relying on Default.
var Default = NewRegistry()

// Register registers builder under provider on Default. See
// Registry.Register.
func Register(provider string, builder Builder) {
	Default.Register(provider, builder)
}

// New resolves and builds cfg against Default. See Registry.New.
func New(cfg ProviderConfig) (bus.Connection, bus.Publisher, bus.Consumer, error) {
	return Default.New(cfg)
}
