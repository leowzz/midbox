APP := midbox
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
DEV_ADDR ?= 127.0.0.1:8080
DEV_WEB_DIR ?= internal/console/web
DEV_ARGS ?=

.PHONY: build run dev test bench release clean

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o dist/$(APP) ./cmd/midbox

run:
	go run ./cmd/midbox serve

dev:
	go run -race ./cmd/midbox serve --debug --addr "$(DEV_ADDR)" --web-dir "$(DEV_WEB_DIR)" $(DEV_ARGS)

test:
	go test -race -v ./...

bench:
	go test -bench=. -benchmem ./internal/services/redis/...

release:
	@mkdir -p dist
	CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-arm64  ./cmd/midbox
	CGO_ENABLED=0 GOOS=darwin  GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-amd64  ./cmd/midbox
	CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-amd64   ./cmd/midbox
	CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-arm64   ./cmd/midbox
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-windows-amd64.exe ./cmd/midbox

clean:
	rm -rf dist
