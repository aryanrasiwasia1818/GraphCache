# GraphCache — common tasks. `make help` lists targets.

BINARY := bin/graphcache

.PHONY: build test race vet fmt bench demo serve clean help

build: ## Build the CLI into bin/graphcache
	go build -o $(BINARY) ./cmd/graphcache

test: ## Run the full test suite
	go test ./...

race: ## Run tests under the race detector
	go test -race ./...

vet: ## Static analysis
	go vet ./...

fmt: ## gofmt all sources
	gofmt -w .

bench: build ## Run the default benchmark
	./$(BINARY) bench

demo: build ## Run the guided demo
	./$(BINARY) demo

serve: build ## Start the HTTP API on :8080
	./$(BINARY) serve

clean: ## Remove build artifacts and local data
	rm -rf bin data

help: ## Show this help
	@grep -E '^[a-z]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'
