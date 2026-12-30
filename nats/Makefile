GO ?= go
COVER_MIN ?= 95
.PHONY: check integration
check:
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }
	$(GO) mod tidy -diff
	$(GO) vet ./...
	$(GO) test -race -shuffle=on ./...
	$(MAKE) integration

integration:
	@set -e; id=$$(docker run -d --rm -p 127.0.0.1::4222 nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6 --jetstream); \
	trap 'docker rm -fv "$$id" >/dev/null' EXIT; \
	MEMO_ADDR=$$(docker port "$$id" 4222/tcp); \
	test -n "$$MEMO_ADDR"; export MEMO_ADDR; \
	$(GO) test -race -count=1 -tags=integration -coverprofile=coverage.out ./...; \
	report=$$($(GO) tool cover -func=coverage.out); \
	printf '%s\n' "$$report" | awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }'
