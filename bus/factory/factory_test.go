package factory

import (
	"context"
	"errors"
	"testing"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// fakeTriple is a minimal Connection+Publisher+Consumer used only to prove,
// at compile time, that Registry.New's return values satisfy the core bus
// interfaces without this test ever naming a real provider adapter.
type fakeTriple struct{}

func (fakeTriple) Connect(ctx context.Context) error { return nil }
func (fakeTriple) Close(ctx context.Context) error   { return nil }
func (fakeTriple) Publish(ctx context.Context, destination string, msg bus.Message) error {
	return nil
}
func (fakeTriple) Consume(ctx context.Context, sources []string, registry *bus.HandlerRegistry, opts ...bus.ConsumeOption) error {
	return nil
}

func fakeBuilder(options map[string]any) (bus.Connection, bus.Publisher, bus.Consumer, error) {
	if options["fail"] == true {
		return nil, nil, nil, errors.New("fake: deliberate builder failure")
	}
	ft := fakeTriple{}
	return ft, ft, ft, nil
}

func TestRegistry_New_KnownProviderResolves(t *testing.T) {
	r := NewRegistry()
	r.Register("fake", fakeBuilder)

	conn, pub, con, err := r.New(ProviderConfig{Provider: "fake", Options: map[string]any{"k": "v"}})
	if err != nil {
		t.Fatalf("New: unexpected error: %v", err)
	}
	if conn == nil || pub == nil || con == nil {
		t.Fatalf("New: expected non-nil Connection/Publisher/Consumer, got (%v, %v, %v)", conn, pub, con)
	}

	// Compile-time-ish assertion that these are the abstractions, not a
	// concrete provider type: the variables above are already typed as
	// bus.Connection / bus.Publisher / bus.Consumer by New's signature.
	var _ bus.Connection = conn
	var _ bus.Publisher = pub
	var _ bus.Consumer = con
}

func TestRegistry_New_UnknownProviderErrorsClearly(t *testing.T) {
	r := NewRegistry()
	r.Register("fake", fakeBuilder)

	conn, pub, con, err := r.New(ProviderConfig{Provider: "does-not-exist"})
	if err == nil {
		t.Fatalf("New: expected an error for an unknown provider, got nil")
	}
	if conn != nil || pub != nil || con != nil {
		t.Fatalf("New: expected all-nil return values alongside an error, got (%v, %v, %v)", conn, pub, con)
	}

	provider, ok := IsUnknownProvider(err)
	if !ok {
		t.Fatalf("IsUnknownProvider(%v) = _, false, want true", err)
	}
	if provider != "does-not-exist" {
		t.Fatalf("IsUnknownProvider(%v) provider = %q, want %q", err, provider, "does-not-exist")
	}

	var upe *UnknownProviderError
	if !errors.As(err, &upe) {
		t.Fatalf("New's error is not (and does not wrap) *UnknownProviderError: %T", err)
	}
}

func TestRegistry_New_UnknownProvider_NeverPanics(t *testing.T) {
	r := NewRegistry() // deliberately empty: nothing registered at all.

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("New panicked on an unknown provider: %v", r)
		}
	}()

	if _, _, _, err := r.New(ProviderConfig{Provider: "anything"}); err == nil {
		t.Fatalf("expected an error, got nil")
	}
}

func TestRegistry_New_PropagatesBuilderError(t *testing.T) {
	r := NewRegistry()
	r.Register("fake", fakeBuilder)

	conn, pub, con, err := r.New(ProviderConfig{Provider: "fake", Options: map[string]any{"fail": true}})
	if err == nil {
		t.Fatalf("New: expected the builder's error to propagate, got nil")
	}
	if conn != nil || pub != nil || con != nil {
		t.Fatalf("New: expected all-nil return values alongside a builder error, got (%v, %v, %v)", conn, pub, con)
	}
}

func TestRegistry_Register_ReplacesPreviousRegistration(t *testing.T) {
	r := NewRegistry()
	callCount := 0
	r.Register("fake", func(options map[string]any) (bus.Connection, bus.Publisher, bus.Consumer, error) {
		callCount++
		return fakeBuilder(options)
	})
	r.Register("fake", fakeBuilder) // replace; the counting builder must never run.

	if _, _, _, err := r.New(ProviderConfig{Provider: "fake"}); err != nil {
		t.Fatalf("New: unexpected error: %v", err)
	}
	if callCount != 0 {
		t.Fatalf("expected the replaced builder to never run, callCount = %d", callCount)
	}
}

func TestPackageLevelRegisterAndNew_UseDefaultRegistry(t *testing.T) {
	// Uses a provider name unlikely to collide with any real adapter's
	// self-registration (e.g. "rabbitmq") against the shared Default
	// registry, to test the package-level convenience functions
	// specifically.
	const provider = "factory-test-fake-provider"
	Register(provider, fakeBuilder)

	conn, pub, con, err := New(ProviderConfig{Provider: provider})
	if err != nil {
		t.Fatalf("New: unexpected error: %v", err)
	}
	if conn == nil || pub == nil || con == nil {
		t.Fatalf("New: expected non-nil triple, got (%v, %v, %v)", conn, pub, con)
	}
}

func TestIsUnknownProvider_FalseForOtherErrors(t *testing.T) {
	if _, ok := IsUnknownProvider(errors.New("some other error")); ok {
		t.Fatalf("IsUnknownProvider: expected false for an unrelated error")
	}
	if _, ok := IsUnknownProvider(nil); ok {
		t.Fatalf("IsUnknownProvider: expected false for a nil error")
	}
}
