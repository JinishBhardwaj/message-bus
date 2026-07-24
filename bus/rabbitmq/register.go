package rabbitmq

import (
	"fmt"
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/factory"
)

// ProviderName is this adapter's registry key: the exact string a
// bus/factory.ProviderConfig.Provider value must equal to select this
// adapter via bus/factory.New. Any other language binding of this bus
// that registers a RabbitMQ provider against an equivalent registry
// pattern (see docs/envelope.md's cross-language intent) MUST use this
// same lowercase string, so that a "provider": "rabbitmq" entry in a
// shared config document means the same broker adapter no matter which
// language's process reads it.
const ProviderName = "rabbitmq"

// init self-registers this adapter into bus/factory's process-wide Default
// registry, following the self-registering pattern documented on
// bus/factory.Registry: a caller of bus/factory need only import this
// package (a blank import, `_
// "github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"`, is
// sufficient and idiomatic if nothing else in this package is referenced
// directly) for factory.New(factory.ProviderConfig{Provider: "rabbitmq",
// ...}) to resolve. This is the RECOMMENDED registration mechanism for a
// provider adapter in this repository, chosen over requiring every
// composition root to write its own explicit factory.Register call,
// because it means "is this provider available" is answered entirely by
// which adapter packages a given binary happens to import -- exactly one
// place to add a second provider (a new adapter package that does the
// same in its own init()), and zero edits to bus/factory or bus core.
func init() {
	factory.Register(ProviderName, build)
}

// build implements bus/factory.Builder for this provider: it interprets
// the opaque options map into a Config and delegates to New. It performs
// no I/O itself (New never dials) -- the caller of bus/factory.New remains
// responsible for calling Connect on the returned bus.Connection, exactly
// as a caller of this package's own New would be.
//
// # Recognized option keys
//
// options follows the key-naming convention documented on
// bus/factory.ProviderConfig: lowercase snake_case keys, plain-data values
// (as produced by decoding a JSON/YAML document into map[string]any).
// Unrecognized keys are ignored rather than erroring, so a single shared
// config document may carry keys meant for other providers alongside
// this one.
//
//	url                 (string, REQUIRED)     -- see Config.URL. e.g.
//	                    "amqp://guest:guest@localhost:5672/".
//	retry_ttls_ms       (list of numbers,       -- milliseconds, ORDERED
//	                    optional)               (index 0 == stage 1); see
//	                    Config.RetryTTLs. Absent or empty uses
//	                    DefaultRetryStageTTLs.
//	reconnect_delay_ms  (number, optional)     -- milliseconds; see
//	                    Config.ReconnectDelay. Absent or zero uses
//	                    DefaultReconnectDelay.
//	prefetch            (number, optional)     -- see Config.Prefetch.
//	                    Absent or zero uses DefaultPrefetch.
//
// Config.Logger has no corresponding options key: an *slog.Logger value
// has no provider-agnostic, plain-data representation, so a
// factory-constructed instance of this adapter always logs via
// slog.Default(). A caller that needs a custom Logger should call
// rabbitmq.New directly instead of going through bus/factory.
func build(options map[string]any) (bus.Connection, bus.Publisher, bus.Consumer, error) {
	cfg, err := configFromOptions(options)
	if err != nil {
		return nil, nil, nil, err
	}
	conn, pub, con := New(cfg)
	return conn, pub, con, nil
}

// configFromOptions converts the opaque options map documented on build
// into a Config, or returns a descriptive error (never a panic) if a
// present key has the wrong type, or the required "url" key is missing.
func configFromOptions(options map[string]any) (Config, error) {
	rawURL, present := options["url"]
	if !present {
		return Config{}, fmt.Errorf("rabbitmq: factory options: %q is required", "url")
	}
	url, ok := rawURL.(string)
	if !ok || url == "" {
		return Config{}, fmt.Errorf("rabbitmq: factory options: %q must be a non-empty string, got %T", "url", rawURL)
	}

	cfg := Config{URL: url}

	if raw, present := options["retry_ttls_ms"]; present {
		ttls, err := optionMillisList(raw)
		if err != nil {
			return Config{}, fmt.Errorf("rabbitmq: factory options: %q: %w", "retry_ttls_ms", err)
		}
		cfg.RetryTTLs = ttls
	}

	if ms, present, err := optionMillis(options, "reconnect_delay_ms"); err != nil {
		return Config{}, err
	} else if present {
		cfg.ReconnectDelay = ms
	}

	if raw, present := options["prefetch"]; present {
		n, err := toInt(raw)
		if err != nil {
			return Config{}, fmt.Errorf("rabbitmq: factory options: %q: %w", "prefetch", err)
		}
		cfg.Prefetch = n
	}

	return cfg, nil
}

// optionMillis reads options[key] as a millisecond count and returns it as
// a time.Duration. present is false (and the error is nil) if key is
// absent from options at all.
func optionMillis(options map[string]any, key string) (d time.Duration, present bool, err error) {
	raw, present := options[key]
	if !present {
		return 0, false, nil
	}
	n, err := toInt(raw)
	if err != nil {
		return 0, false, fmt.Errorf("rabbitmq: factory options: %q: %w", key, err)
	}
	return time.Duration(n) * time.Millisecond, true, nil
}

// optionMillisList reads raw as an ordered list of millisecond counts
// (index 0 == stage 1) and returns it as a []time.Duration. Accepts the two
// list shapes map[string]any commonly holds: []any (constructed directly
// in Go code, or produced by encoding/json's decoding of a JSON array) --
// any other shape, or any non-numeric element, is a descriptive error.
func optionMillisList(raw any) ([]time.Duration, error) {
	list, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("must be a list of numbers, got %T", raw)
	}
	out := make([]time.Duration, 0, len(list))
	for i, v := range list {
		n, err := toInt(v)
		if err != nil {
			return nil, fmt.Errorf("index %d: %w", i, err)
		}
		out = append(out, time.Duration(n)*time.Millisecond)
	}
	return out, nil
}

// toInt accepts the numeric types map[string]any commonly holds -- int
// (constructed directly in Go code) and float64 (produced by
// encoding/json's decoding of a JSON document into map[string]any) -- and
// returns a descriptive error for anything else.
func toInt(v any) (int, error) {
	switch n := v.(type) {
	case int:
		return n, nil
	case int64:
		return int(n), nil
	case float64:
		return int(n), nil
	default:
		return 0, fmt.Errorf("must be a number, got %T", v)
	}
}
