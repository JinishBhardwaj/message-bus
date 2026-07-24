package rabbitmq

import (
	"log/slog"
	"reflect"
	"testing"
	"time"
)

func TestConfigWithDefaults(t *testing.T) {
	customLogger := slog.New(slog.NewTextHandler(nil, nil))
	customTTLs := []time.Duration{1234, 5678}

	tests := []struct {
		name string
		in   Config
		want Config
	}{
		{
			name: "all zero -> all defaults",
			in:   Config{URL: "amqp://x"},
			want: Config{URL: "amqp://x", RetryTTLs: DefaultRetryStageTTLs, ReconnectDelay: DefaultReconnectDelay, Prefetch: DefaultPrefetch, Logger: slog.Default()},
		},
		{
			name: "negative prefetch -> default",
			in:   Config{URL: "amqp://x", Prefetch: -1},
			want: Config{URL: "amqp://x", RetryTTLs: DefaultRetryStageTTLs, ReconnectDelay: DefaultReconnectDelay, Prefetch: DefaultPrefetch, Logger: slog.Default()},
		},
		{
			name: "empty (non-nil) RetryTTLs -> default",
			in:   Config{URL: "amqp://x", RetryTTLs: []time.Duration{}},
			want: Config{URL: "amqp://x", RetryTTLs: DefaultRetryStageTTLs, ReconnectDelay: DefaultReconnectDelay, Prefetch: DefaultPrefetch, Logger: slog.Default()},
		},
		{
			name: "explicit overrides preserved",
			in:   Config{URL: "amqp://x", RetryTTLs: customTTLs, ReconnectDelay: 5678, Prefetch: 99, Logger: customLogger},
			want: Config{URL: "amqp://x", RetryTTLs: customTTLs, ReconnectDelay: 5678, Prefetch: 99, Logger: customLogger},
		},
		{
			name: "nil logger -> slog.Default()",
			in:   Config{URL: "amqp://x"},
			want: Config{URL: "amqp://x", RetryTTLs: DefaultRetryStageTTLs, ReconnectDelay: DefaultReconnectDelay, Prefetch: DefaultPrefetch, Logger: slog.Default()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.in.withDefaults()
			if got.URL != tt.want.URL {
				t.Errorf("URL = %q, want %q", got.URL, tt.want.URL)
			}
			if !reflect.DeepEqual(got.RetryTTLs, tt.want.RetryTTLs) {
				t.Errorf("RetryTTLs = %v, want %v", got.RetryTTLs, tt.want.RetryTTLs)
			}
			if got.ReconnectDelay != tt.want.ReconnectDelay {
				t.Errorf("ReconnectDelay = %v, want %v", got.ReconnectDelay, tt.want.ReconnectDelay)
			}
			if got.Prefetch != tt.want.Prefetch {
				t.Errorf("Prefetch = %d, want %d", got.Prefetch, tt.want.Prefetch)
			}
			if got.Logger != tt.want.Logger {
				t.Errorf("Logger = %v, want %v", got.Logger, tt.want.Logger)
			}
		})
	}
}

// TestConfigWithDefaults_NeverAliasesCallerSlice confirms withDefaults
// copies RetryTTLs rather than aliasing the caller's backing array: mutating
// the caller's slice after calling withDefaults must never affect the
// returned Config.
func TestConfigWithDefaults_NeverAliasesCallerSlice(t *testing.T) {
	in := []time.Duration{time.Second, 2 * time.Second}
	cfg := Config{URL: "amqp://x", RetryTTLs: in}
	out := cfg.withDefaults()

	in[0] = 999 * time.Hour

	if out.RetryTTLs[0] != time.Second {
		t.Fatalf("withDefaults() aliased the caller's slice: out.RetryTTLs[0] = %v, want unchanged %v", out.RetryTTLs[0], time.Second)
	}
}

// TestDefaultRetryStageTTLs_NeverMutatedByWithDefaults confirms that
// repeatedly calling withDefaults on a zero-value RetryTTLs Config never
// returns a slice that aliases (and could mutate) the shared
// DefaultRetryStageTTLs package variable.
func TestDefaultRetryStageTTLs_NeverMutatedByWithDefaults(t *testing.T) {
	original := append([]time.Duration(nil), DefaultRetryStageTTLs...)

	out := Config{URL: "amqp://x"}.withDefaults()
	out.RetryTTLs[0] = 999 * time.Hour

	if !reflect.DeepEqual(DefaultRetryStageTTLs, original) {
		t.Fatalf("DefaultRetryStageTTLs was mutated: got %v, want %v", DefaultRetryStageTTLs, original)
	}
}
