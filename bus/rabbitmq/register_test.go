package rabbitmq

import (
	"reflect"
	"testing"
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/factory"
)

func TestConfigFromOptions(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]any
		want    Config
		wantErr bool
	}{
		{
			name:    "url only -> zero-value tunables",
			options: map[string]any{"url": "amqp://guest:guest@localhost:5672/"},
			want:    Config{URL: "amqp://guest:guest@localhost:5672/"},
		},
		{
			name: "all keys, int values",
			options: map[string]any{
				"url":                "amqp://x",
				"retry_ttls_ms":      []any{300000, 3600000, 21600000},
				"reconnect_delay_ms": 3000,
				"prefetch":           32,
			},
			want: Config{
				URL:            "amqp://x",
				RetryTTLs:      []time.Duration{5 * time.Minute, time.Hour, 6 * time.Hour},
				ReconnectDelay: 3 * time.Second,
				Prefetch:       32,
			},
		},
		{
			name: "all keys, float64 values (as decoded from JSON)",
			options: map[string]any{
				"url":                "amqp://x",
				"retry_ttls_ms":      []any{float64(300000), float64(3600000), float64(21600000)},
				"reconnect_delay_ms": float64(3000),
				"prefetch":           float64(32),
			},
			want: Config{
				URL:            "amqp://x",
				RetryTTLs:      []time.Duration{5 * time.Minute, time.Hour, 6 * time.Hour},
				ReconnectDelay: 3 * time.Second,
				Prefetch:       32,
			},
		},
		{
			name:    "missing url",
			options: map[string]any{},
			wantErr: true,
		},
		{
			name:    "empty url",
			options: map[string]any{"url": ""},
			wantErr: true,
		},
		{
			name:    "wrong type url",
			options: map[string]any{"url": 123},
			wantErr: true,
		},
		{
			name:    "wrong shape retry_ttls_ms (not a list)",
			options: map[string]any{"url": "amqp://x", "retry_ttls_ms": "not-a-list"},
			wantErr: true,
		},
		{
			name:    "wrong type element within retry_ttls_ms",
			options: map[string]any{"url": "amqp://x", "retry_ttls_ms": []any{300000, "not-a-number"}},
			wantErr: true,
		},
		{
			name:    "wrong type reconnect_delay_ms",
			options: map[string]any{"url": "amqp://x", "reconnect_delay_ms": "not-a-number"},
			wantErr: true,
		},
		{
			name:    "wrong type prefetch",
			options: map[string]any{"url": "amqp://x", "prefetch": "not-a-number"},
			wantErr: true,
		},
		{
			name: "unrecognized keys are ignored",
			options: map[string]any{
				"url":                         "amqp://x",
				"some_other_provider_setting": "irrelevant",
			},
			want: Config{URL: "amqp://x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configFromOptions(tt.options)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("configFromOptions(%v) = _, nil, want an error", tt.options)
				}
				return
			}
			if err != nil {
				t.Fatalf("configFromOptions(%v) unexpected error: %v", tt.options, err)
			}
			if got.URL != tt.want.URL || got.ReconnectDelay != tt.want.ReconnectDelay || got.Prefetch != tt.want.Prefetch {
				t.Fatalf("configFromOptions(%v) = %+v, want %+v", tt.options, got, tt.want)
			}
			if !reflect.DeepEqual(got.RetryTTLs, tt.want.RetryTTLs) {
				t.Fatalf("configFromOptions(%v).RetryTTLs = %v, want %v", tt.options, got.RetryTTLs, tt.want.RetryTTLs)
			}
		})
	}
}

func TestBuild_ReturnsWorkingAbstractions(t *testing.T) {
	conn, pub, con, err := build(map[string]any{"url": "amqp://guest:guest@localhost:5672/"})
	if err != nil {
		t.Fatalf("build: unexpected error: %v", err)
	}
	if conn == nil || pub == nil || con == nil {
		t.Fatalf("build: expected non-nil triple, got (%v, %v, %v)", conn, pub, con)
	}
	var (
		_ bus.Connection = conn
		_ bus.Publisher  = pub
		_ bus.Consumer   = con
	)
}

func TestBuild_MissingURL_ErrorsClearly(t *testing.T) {
	conn, pub, con, err := build(map[string]any{})
	if err == nil {
		t.Fatalf("build: expected an error for missing url, got nil")
	}
	if conn != nil || pub != nil || con != nil {
		t.Fatalf("build: expected all-nil triple alongside an error, got (%v, %v, %v)", conn, pub, con)
	}
}

// TestSelfRegistration_ResolvesViaDefaultRegistry proves this package's
// init() actually ran and registered ProviderName against
// bus/factory.Default -- the exact mechanism a caller relies on when it
// merely imports (even blank-imports) this package before calling
// factory.New.
func TestSelfRegistration_ResolvesViaDefaultRegistry(t *testing.T) {
	conn, pub, con, err := factory.New(factory.ProviderConfig{
		Provider: ProviderName,
		Options:  map[string]any{"url": "amqp://guest:guest@localhost:5672/"},
	})
	if err != nil {
		t.Fatalf("factory.New(%q): unexpected error: %v", ProviderName, err)
	}
	if conn == nil || pub == nil || con == nil {
		t.Fatalf("factory.New(%q): expected non-nil triple, got (%v, %v, %v)", ProviderName, conn, pub, con)
	}
}
