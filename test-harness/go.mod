module github.com/JinishBhardwaj/message-bus-golang/test-harness

go 1.23

require (
	github.com/JinishBhardwaj/message-bus-contracts/messages v0.1.0
	github.com/JinishBhardwaj/message-bus-golang v0.0.0
	google.golang.org/protobuf v1.36.11
)

require (
	github.com/JinishBhardwaj/message-bus-contracts/envelope v0.1.0 // indirect
	github.com/rabbitmq/amqp091-go v1.13.0 // indirect
)

// DEV wiring only, mirroring the pattern in the root module's go.mod
// (message-bus-golang/go.mod) exactly: resolve every contract/library
// module this harness needs against sibling checkouts instead of fetched
// module versions. PROD MUST instead depend on versioned requires (git
// tags) with these replace directives removed.
//
// This is the ONE place in the whole repository allowed to require the
// message-bus-contracts/messages (business messages) artifact: the harness
// is a standalone module specifically so that requirement never leaks into
// the bus library module's own go.mod (root go.mod), which per A1 must
// require only the envelope contract, never messages. See this module's
// go.mod header note and roundtrip_test.go's package doc comment.
replace github.com/JinishBhardwaj/message-bus-golang => ../

replace github.com/JinishBhardwaj/message-bus-contracts/envelope => ../../message-bus-contracts/envelope

replace github.com/JinishBhardwaj/message-bus-contracts/messages => ../../message-bus-contracts/messages
