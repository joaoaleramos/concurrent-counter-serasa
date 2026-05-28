# Makefile for github.com/joaoaleramos/concurrent-counter
#
# Layout assumptions:
#   ./response_analyser   library package under test
#   ./cmd/demo            executable demo
#
# Conventions:
#   - All targets are .PHONY (no real files produced at the target name).
#   - Optional tools (golangci-lint) degrade gracefully when missing.

SHELL := /usr/bin/env bash
PKG   := ./...
LIB   := ./response_analyser/...
BIN   := bin/demo
GO    ?= go

.PHONY: all build demo test race bench cover cover-html vet lint tidy escape run docker-build docker-run clean help

all: vet test race ## Default target: vet + test + race

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the demo binary into ./bin
	@mkdir -p bin
	$(GO) build -trimpath -ldflags="-s -w" -o $(BIN) ./cmd/demo

demo: build ## Alias of build

test: ## Run unit tests
	$(GO) test $(PKG) -count=1 -timeout 60s

race: ## Run tests with the race detector
	$(GO) test $(PKG) -race -count=1 -timeout 120s

bench: ## Run benchmarks (allocations reported)
	$(GO) test $(LIB) -run=NONE -bench=. -benchmem -count=1 -timeout 120s

cover: ## Run tests with coverage
	$(GO) test $(LIB) -count=1 -covermode=atomic -coverprofile=coverage.out
	@$(GO) tool cover -func=coverage.out | tail -1

cover-html: cover ## Open HTML coverage report
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "open coverage.html in your browser"

vet: ## go vet
	$(GO) vet $(PKG)

lint: ## golangci-lint (skipped if not installed)
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		echo "golangci-lint not installed — skipping (install: https://golangci-lint.run)"; \
	fi

tidy: ## go mod tidy
	$(GO) mod tidy

escape: ## Print escape analysis for the library
	$(GO) build -gcflags='-m=1' $(LIB) 2>&1 | grep -E "response_analyser/" || true

run: build ## Run the demo for 10s
	$(BIN) --run-for=10s

# ---- Docker ---------------------------------------------------------------

IMG ?= concurrent-counter:dev

docker-build: ## Build a minimal container image of the demo
	docker build -t $(IMG) .

docker-run: ## Run the demo image for 5s
	docker run --rm $(IMG) --run-for=5s

clean: ## Remove generated artifacts
	rm -rf bin coverage.out coverage.html
