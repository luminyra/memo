GO ?= go
COVER_MIN ?= 95
.PHONY: check integration
check:
	@test -z "$$(gofmt -l .)"
	$(GO) mod tidy -diff
	$(GO) vet ./...
	$(GO) test -race -shuffle=on ./...
	$(MAKE) integration

integration:
	@set -e; id=$$(docker run -d --rm -p 127.0.0.1::6379 redis:8.12.2-alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2); \
	trap 'docker rm -fv "$$id" >/dev/null' EXIT; \
	export MEMO_ADDR=$$(docker port "$$id" 6379/tcp); \
	$(GO) test -race -count=1 -tags=integration -coverprofile=coverage.out ./...; \
	$(GO) tool cover -func=coverage.out | awk '/^total:/ {print; exit !($$NF+0 >= $(COVER_MIN))}'
