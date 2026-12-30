# Development tasks. Run `make` or `make help` to list them.

GO    ?= go
BENCH ?= .
COUNT ?= 6
COVER_MIN ?= 95

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test race cover bench check clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

tidy: ## Fail if go.mod or go.sum need tidying
	$(GO) mod tidy -diff

vet: ## Run go vet
	$(GO) vet ./...

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run the tests
	$(GO) test -count=1 ./...

race: ## Run the tests with the race detector, in random order
	$(GO) test -race -count=1 -shuffle=on ./...

cover: ## Run shuffled race tests and check library coverage against COVER_MIN percent
	$(GO) test -race -count=1 -shuffle=on -coverpkg=. -coverprofile=coverage.out ./...
	@report=$$($(GO) tool cover -func=coverage.out) || exit 1; \
	printf '%s\n' "$$report" | awk -v min="$(COVER_MIN)" '/^total:/ { print "coverage: " $$NF " (minimum " min "%)"; ok = ($$NF+0 >= min) } END { exit !ok }'

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) . | tee bench.txt


check: fmt-check tidy vet fix cover ## Run the same checks as CI

clean: ## Remove files created by cover and bench
	rm -f coverage.out bench.txt

.PHONY: integration
integration: ## Run both adapter suites against disposable Docker servers
	$(MAKE) -C nats integration
	$(MAKE) -C redis integration
