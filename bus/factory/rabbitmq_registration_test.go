// This file lives in the external test package factory_test (not factory)
// specifically so it can import both bus/factory and bus/rabbitmq without
// creating an import cycle: bus/rabbitmq imports bus/factory (in
// register.go, to self-register in an init()), so the plain factory
// package itself must never import bus/rabbitmq. An external test package
// is a distinct compilation unit from factory, so it may safely depend on
// both.
package factory_test

import (
	"testing"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/factory"

	// Blank import: only rabbitmq's init() self-registration side effect is
	// wanted here, exactly as a real composition root would import this
	// adapter package for the same reason. This is the integration proof
	// that the registration mechanism documented on bus/factory.Registry
	// and bus/rabbitmq/register.go actually wires "rabbitmq" up end to end.
	_ "github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

func TestFactory_KnownProvider_Rabbitmq_ResolvesToWorkingAbstractions(t *testing.T) {
	conn, pub, con, err := factory.New(factory.ProviderConfig{
		Provider: "rabbitmq",
		Options: map[string]any{
			"url": "amqp://guest:guest@localhost:5672/",
		},
	})
	if err != nil {
		t.Fatalf("factory.New(rabbitmq): unexpected error: %v", err)
	}

	// The whole point under test: these are the provider-agnostic
	// abstractions, never a concrete *rabbitmq.Connection/etc, and this
	// test file never imports amqp091-go.
	var (
		_ bus.Connection = conn
		_ bus.Publisher  = pub
		_ bus.Consumer   = con
	)
	if conn == nil || pub == nil || con == nil {
		t.Fatalf("factory.New(rabbitmq): expected non-nil triple, got (%v, %v, %v)", conn, pub, con)
	}
}

func TestFactory_Rabbitmq_MissingURL_ErrorsClearly(t *testing.T) {
	_, _, _, err := factory.New(factory.ProviderConfig{
		Provider: "rabbitmq",
		Options:  map[string]any{},
	})
	if err == nil {
		t.Fatalf("factory.New(rabbitmq) with no url: expected an error, got nil")
	}
}

func TestFactory_UnknownProvider_ErrorsClearly_NotPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("factory.New panicked on an unknown provider: %v", r)
		}
	}()

	_, _, _, err := factory.New(factory.ProviderConfig{Provider: "does-not-exist"})
	if err == nil {
		t.Fatalf("expected an error for an unknown provider, got nil")
	}
	if provider, ok := factory.IsUnknownProvider(err); !ok || provider != "does-not-exist" {
		t.Fatalf("IsUnknownProvider(%v) = %q, %v, want %q, true", err, provider, ok, "does-not-exist")
	}
}
