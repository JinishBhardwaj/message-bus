package rabbitmq

import "testing"

func TestRetryStageQueueAndRoutingKeyNaming(t *testing.T) {
	const source = "orders.created"

	if got, want := RetryStageQueueName(source, 1), "orders.created.retry.1"; got != want {
		t.Errorf("RetryStageQueueName(source, 1) = %q, want %q", got, want)
	}
	if got, want := RetryStageQueueName(source, 2), "orders.created.retry.2"; got != want {
		t.Errorf("RetryStageQueueName(source, 2) = %q, want %q", got, want)
	}
	if got, want := RetryStageQueueName(source, 3), "orders.created.retry.3"; got != want {
		t.Errorf("RetryStageQueueName(source, 3) = %q, want %q", got, want)
	}

	// Routing keys are always identical to the corresponding queue name —
	// see topology.go and doc.go for why this package never distinguishes
	// the two.
	for stage := 1; stage <= 3; stage++ {
		if got, want := RetryStageRoutingKey(source, stage), RetryStageQueueName(source, stage); got != want {
			t.Errorf("RetryStageRoutingKey(source, %d) = %q, want %q", stage, got, want)
		}
	}
}

func TestParkingQueueAndRoutingKeyNaming(t *testing.T) {
	const source = "orders.created"

	if got, want := ParkingQueueName(source), "orders.created.parking"; got != want {
		t.Errorf("ParkingQueueName() = %q, want %q", got, want)
	}
	if got, want := ParkingRoutingKey(source), ParkingQueueName(source); got != want {
		t.Errorf("ParkingRoutingKey() = %q, want %q", got, want)
	}
}

func TestParseRetryStage(t *testing.T) {
	const source = "orders.created"

	tests := []struct {
		name      string
		queue     string
		wantStage int
		wantOK    bool
	}{
		{"stage 1", "orders.created.retry.1", 1, true},
		{"stage 2", "orders.created.retry.2", 2, true},
		{"stage 12 (multi-digit)", "orders.created.retry.12", 12, true},
		{"this source's own main queue is not a retry-stage queue", "orders.created", 0, false},
		{"this source's own parking queue is not a retry-stage queue", "orders.created.parking", 0, false},
		{"a different source's retry-stage queue", "shipments.created.retry.1", 0, false},
		{"prefix match but non-numeric suffix", "orders.created.retry.abc", 0, false},
		{"prefix match but empty suffix", "orders.created.retry.", 0, false},
		{"stage 0 is never valid (1-indexed)", "orders.created.retry.0", 0, false},
		{"negative stage is never valid", "orders.created.retry.-1", 0, false},
		{"unrelated queue name entirely", "some.other.queue", 0, false},
		{"empty queue name", "", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stage, ok := ParseRetryStage(tt.queue, source)
			if ok != tt.wantOK || stage != tt.wantStage {
				t.Errorf("ParseRetryStage(%q, %q) = (%d, %v), want (%d, %v)", tt.queue, source, stage, ok, tt.wantStage, tt.wantOK)
			}
		})
	}
}

func TestFixedTopologyConstantsAreStable(t *testing.T) {
	// These exact literal values are the wire contract a second language
	// binding must hardcode independently (see doc.go). This test exists
	// purely as a tripwire: changing any of these values is a breaking,
	// cross-language change and must never happen silently as a
	// refactor/typo.
	cases := []struct{ got, want string }{
		{MainExchange, "bus.topic"},
		{MainExchangeType, "topic"},
		{DLXExchange, "bus.dlx"},
		{DLXExchangeType, "topic"},
		{RetryQueueSuffix, ".retry"},
		{ParkingQueueSuffix, ".parking"},
		{HeaderFailureReason, "x-bus-failure-reason"},
		{ContentType, "application/vnd.google.protobuf; proto=messagebus.envelope.v1.Envelope"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("got %q, want %q", c.got, c.want)
		}
	}

	if len(DefaultRetryStageTTLs) != 3 {
		t.Fatalf("len(DefaultRetryStageTTLs) = %d, want 3", len(DefaultRetryStageTTLs))
	}
	if DefaultRetryStageTTLs[0].Minutes() != 5 {
		t.Errorf("DefaultRetryStageTTLs[0] = %v, want 5m", DefaultRetryStageTTLs[0])
	}
	if DefaultRetryStageTTLs[1].Hours() != 1 {
		t.Errorf("DefaultRetryStageTTLs[1] = %v, want 1h", DefaultRetryStageTTLs[1])
	}
	if DefaultRetryStageTTLs[2].Hours() != 6 {
		t.Errorf("DefaultRetryStageTTLs[2] = %v, want 6h", DefaultRetryStageTTLs[2])
	}
}
