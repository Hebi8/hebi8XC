GO_RACE_FLAGS ?= -count=1

ifeq ($(shell uname -s),Darwin)
export TMPDIR := /private/tmp
endif

.PHONY: check check-privacy check-test-health check-attribution fmt-check vet build cross-build test-fast test smoke demo

check: check-privacy check-test-health check-attribution fmt-check vet build cross-build test

check-privacy:
	sh ./scripts/check-privacy.sh

check-test-health:
	sh ./scripts/check-test-health.sh

check-attribution:
	python3 ./scripts/check-attribution.py

fmt-check:
	test -z "$$(gofmt -l .)"

vet:
	CGO_ENABLED=0 go vet ./...

build:
	CGO_ENABLED=0 go build -o h8c ./cmd/h8c

cross-build:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./...
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...

test-fast:
	CGO_ENABLED=0 go test -count=1 ./...

test:
	go test -race $(GO_RACE_FLAGS) ./...

smoke:
	go run ./scripts/websmoke

demo:
	go run ./scripts/demo
