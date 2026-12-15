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
	@set -e; id=$$(docker run -d --rm -p 127.0.0.1::4222 nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6 --jetstream); \
	trap 'docker rm -fv "$$id" >/dev/null' EXIT; \
	export MEMO_ADDR=$$(docker port "$$id" 4222/tcp); \
	$(GO) test -race -count=1 -tags=integration -coverprofile=coverage.out ./...; \
	$(GO) tool cover -func=coverage.out | awk '/^total:/ {print; exit !($$NF+0 >= $(COVER_MIN))}'
