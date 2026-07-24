// Package harness is the Go DRIVER for the live cross-language round-trip
// test harness (task XRT-GO-HARNESS, cycle 2, X-RT-REBUILD). It starts a
// real RabbitMQ via docker-compose and drives BOTH the Go bus library
// (github.com/JinishBhardwaj/message-bus-golang/bus,
// .../bus/rabbitmq) and a Python worker (python_helper.py, a sibling CLI
// script owned by messagebus-python-engineer, invoked via os/exec) to prove
// Go and Python produce/consume wire-compatible protobuf envelopes over the
// same broker.
//
// # Why this is its own Go module (the A1 module-boundary fix)
//
// The bus library module's own go.mod
// (github.com/JinishBhardwaj/message-bus-golang, the repository root)
// requires ONLY the envelope contract module
// (github.com/JinishBhardwaj/message-bus-contracts/envelope) — never the
// separate business-messages module
// (github.com/JinishBhardwaj/message-bus-contracts/messages). That is A1
// and it is deliberately verified: `go list -m all` from the repository
// root must never list the messages module.
//
// This harness needs the sample business types
// (messagesv1.PingRequest/PongResponse) to exercise typed dispatch and RPC
// against a real Python peer, so it MUST NOT live inside the bus library
// module — doing so would force the root go.mod to require messages,
// violating A1. Instead, this whole test-harness/ directory is its own,
// separate Go module (see go.mod in this directory): it requires the bus
// library module (via a local `replace` pointing at the parent directory,
// mirroring the root go.mod's own dev-wiring pattern for the envelope
// module), the envelope module, AND the messages module. The messagesv1
// import exists ONLY inside this module — never inside bus/ or
// bus/rabbitmq/.
//
// # Fast default, opt-in live suite
//
// Every test in this package that talks to a real broker or shells out to
// python_helper.py is gated behind requireXRT (MSGBUS_X_RT=1): a plain `go
// test ./...` in this module never requires Docker or a real broker.
//
// # python_helper.py CLI contract this harness drives
//
// python_helper.py (this directory) is invoked as
// `python3 python_helper.py <subcommand> <args...>`; its stdout is JSON
// (parsed by this package), and its stderr is free-form logging (streamed
// to t.Log for debugging, never parsed). The exact subcommands and
// argument order this harness invokes are:
//
//	publish-ping <routing_key> <text>
//	consume-ping <queue> <timeout_s> [fail_count]
//	consume-unregistered <queue> <timeout_s>
//	rpc-serve-ping <queue> <timeout_s>
//	rpc-call-ping <destination> <text> <timeout_s>
//	rpc-serve-error <queue> <timeout_s>
//
// See roundtrip_test.go for exactly which scenario invokes which
// subcommand/args, and harness_python.go for the process-management/JSON-
// parsing plumbing shared by all of them.
//
// # S3 tiered-retry TTL coordination (cross-agent requirement, flagged)
//
// bus/rabbitmq's tiered-retry topology (see that package's topology.go/
// doc.go) requires every process that might declare a given source's queue
// topology to agree, byte-for-byte, on the ordered list of per-stage retry
// TTLs (Config.RetryTTLs / rabbitmq.DefaultRetryStageTTLs) — AMQP queue
// (re)declaration with different arguments against an already-existing
// queue is a hard 406 PRECONDITION_FAILED channel error, not a harmless
// no-op. The package default (rabbitmq.DefaultRetryStageTTLs, 5m/1h/6h) is
// intentionally NOT used for this harness's tiered-retry scenario (S3):
// waiting out real 5-minute/1-hour/6-hour TTLs is incompatible with a
// bounded automated test. Instead, S3 uses a short, harness-local override
// — xrtRetryTTLs in roundtrip_test.go (2s/3s/4s) — and this harness's own
// Go side deliberately declares that source's topology FIRST (before ever
// starting the corresponding python_helper.py subprocess), so the queue
// arguments those short TTLs imply are what actually gets declared on the
// broker.
//
// This is a genuine CROSS-AGENT COORDINATION REQUIREMENT this file cannot
// satisfy unilaterally: python_helper.py's own Config for the SAME queue
// name used by S3 must resolve to the IDENTICAL ordered TTL list (2s, 3s,
// 4s) — e.g. because python_helper.py hardcodes the same short, test-only
// values for its own Config, or reads them from a matching environment
// variable/CLI convention — or its first attempt to touch that queue
// (declare or consume) will fail with a 406 the moment it disagrees with
// what this harness already declared. This is called out again at the S3
// test itself (see testTieredRetryDeadLetter in roundtrip_test.go) and was
// reported to the orchestrator as a coordination item, not guessed at
// silently.
package harness
