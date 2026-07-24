# Makefile -- build/dev tooling for message-bus-golang (C3-GO-TOOLING).
#
# This is a library, not a service: there is no Dockerfile here, and
# nothing beyond the RabbitMQ broker (docker-compose.yml, this directory)
# is sensibly containerized. `docker compose` here exists purely to give
# local dev/CI a real broker to talk to.
#
# Two independent RabbitMQ composes exist in this repo, on purpose:
#   * ./docker-compose.yml (this directory)     -- plain local dev broker,
#     for manually exercising bus/rabbitmq against a real broker. Managed
#     by the broker-up/broker-down targets below.
#   * ./test-harness/docker-compose.yml          -- belongs to the separate
#     test-harness module and is started/stopped BY test-harness's own Go
#     test code (harness_docker.go's startRabbitMQ/stopRabbitMQ), on fixed
#     host ports 5672/15672, every time TestCrossLanguageRoundTrip runs.
#     test-integration (below) additionally brings it up/down at the
#     Makefile level too, belt-and-suspenders, so the broker is guaranteed
#     torn down even if the go test binary itself panics before its own
#     defer runs.
# Do not point broker-up/broker-down at test-harness/docker-compose.yml --
# they are deliberately kept separate so a plain dev broker session never
# collides with (or is torn down by) an integration test run, and vice
# versa.

SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check tidy test test-integration ci check broker-up broker-down up down

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the module (go build ./...)
	go build ./...

vet: ## Run go vet ./...
	go vet ./...

fmt: ## Auto-format all Go files (gofmt -w .)
	gofmt -w .

fmt-check: ## Fail if gofmt would reformat any file (never auto-formats)
	@files="$$(gofmt -l .)"; \
	if [ -n "$$files" ]; then \
		echo "gofmt: the following files are not formatted (run 'gofmt -w' locally, this target will not do it for you):"; \
		echo "$$files"; \
		exit 1; \
	fi

tidy: ## Run go mod tidy on the root module (test-harness is a separate module -- run `go mod tidy` inside test-harness/ yourself)
	go mod tidy

test: ## Run unit tests (go test ./bus/...)
	go test ./bus/...

ci: build vet fmt-check ## Run the required CI sequence (build + vet + fmt-check + race unit tests)
	go test ./bus/... -race

check: ci ## Alias for ci

# test-integration runs the LIVE cross-language round-trip suite, which
# lives in the test-harness module (its own go.mod, sibling of this
# repo's). It is gated behind MSGBUS_X_RT=1 (test-harness's own
# requireXRT helper skips everything otherwise) and run with -race.
#
# Requirements THIS target assumes the caller already has in place (it does
# not set these up itself):
#   * Docker + `docker compose` on PATH, for the RabbitMQ broker.
#   * A Python 3.12 venv, ACTIVE / on PATH, with message-bus-python
#     (editable install, [rabbitmq] extra) and
#     message-bus-contracts/envelope (editable install) both installed into
#     it. test-harness/python_helper.py shells out to a bare `python3` --
#     an unadorned system python3 (e.g. 3.11, with none of these deps) will
#     NOT work; you must have that 3.12 venv's bin/ ahead of the system
#     python3 on PATH before invoking this target.
#
# The broker is brought up via test-harness's own compose file (the one
# the live test's fixed ports 5672/15672 actually correspond to) and always
# torn down afterwards regardless of the test run's outcome -- the
# subshell + `status=$$?` + unconditional teardown + `exit $$status`
# pattern below, never a bare `&&` chain that would skip teardown on
# failure.
test-integration: ## Run live cross-language round-trip (needs Docker + Python 3.12 venv)
	@python3 -c "from messagebus.envelope.v1 import envelope_pb2" 2>/dev/null || \
		{ echo "test-integration: bare 'python3' ($$(command -v python3)) cannot import messagebus.envelope -- activate the message-bus-python .venv (message-bus-python/.venv/bin/activate) so its bin/ is ahead of the system python3 on PATH, then retry." >&2; exit 1; }
	docker compose -f test-harness/docker-compose.yml up -d
	( cd test-harness && MSGBUS_X_RT=1 go test ./... -race -run TestCrossLanguageRoundTrip -v ) ; status=$$? ; \
	docker compose -f test-harness/docker-compose.yml down -v ; \
	exit $$status

broker-up: ## Start local RabbitMQ dev broker
	docker compose up -d
	@echo "waiting for rabbitmq to report healthy..."
	@for i in $$(seq 1 30); do \
		cid="$$(docker compose ps -q rabbitmq)"; \
		if [ -n "$$cid" ]; then \
			health="$$(docker inspect --format='{{.State.Health.Status}}' $$cid 2>/dev/null)"; \
			if [ "$$health" = "healthy" ]; then echo "rabbitmq is healthy"; exit 0; fi; \
		fi; \
		sleep 2; \
	done; \
	echo "timed out waiting for rabbitmq to report healthy (continuing anyway -- inspect with 'docker compose ps')"

broker-down: ## Stop local RabbitMQ dev broker
	docker compose down -v

up: broker-up ## Alias for broker-up

down: broker-down ## Alias for broker-down
