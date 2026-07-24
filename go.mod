module github.com/JinishBhardwaj/message-bus-golang

go 1.23

require (
	github.com/JinishBhardwaj/message-bus-contracts/envelope v0.1.0
	github.com/rabbitmq/amqp091-go v1.13.0
	google.golang.org/protobuf v1.36.11
)

// DEV wiring only: resolves the envelope contract module against this
// sibling checkout instead of a fetched module version. PROD MUST instead
// depend on a versioned require against the envelope git tag (e.g.
// envelope/v0.1.0, message-bus-contracts) with this replace directive
// removed — never against the message-bus-business-messages artifact,
// which this module has zero dependency on (bus/doc.go).
replace github.com/JinishBhardwaj/message-bus-contracts/envelope => ../message-bus-contracts/envelope
