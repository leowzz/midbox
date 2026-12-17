APP := midbox
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
DEV_ADDR ?= 127.0.0.1:8080
DEV_UI_PORT ?= 5173
DEV_ARGS ?=

.PHONY: build-ui build run dev dev-api dev-ui test smoke smoke-svc bench release clean

build-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	pnpm --dir web build

build: build-ui
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o dist/$(APP) ./cmd/midbox

run:
	go run ./cmd/midbox serve

dev-api:
	go run -race ./cmd/midbox serve --debug --addr "$(DEV_ADDR)" $(DEV_ARGS)

dev-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	MIDBOX_API_URL="http://$(DEV_ADDR)" pnpm --dir web dev --port "$(DEV_UI_PORT)"

dev:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	@echo "Starting MidBox API (http://$(DEV_ADDR)) + Vite HMR (http://127.0.0.1:$(DEV_UI_PORT))..."
	@sh -c 'trap "kill 0" INT TERM EXIT; \
		go run -race ./cmd/midbox serve --debug --addr "$(DEV_ADDR)" $(DEV_ARGS) & \
		MIDBOX_API_URL="http://$(DEV_ADDR)" pnpm --dir web dev --port "$(DEV_UI_PORT)" & \
		wait'

test:
	go test -race -v ./...

smoke:
	go test -race -v -count=1 ./test/smoke/...

# Run a single middleware smoke suite: make smoke-svc SVC=Kafka
# (or: go test -race -v ./test/smoke -run TestSmokeKafka)
smoke-svc:
	go test -race -v -count=1 ./test/smoke -run "TestSmoke$(SVC)"

bench:
	go test -bench=. -benchmem ./internal/services/...

release: build-ui
	@mkdir -p dist
	CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-arm64  ./cmd/midbox
	CGO_ENABLED=0 GOOS=darwin  GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-amd64  ./cmd/midbox
	CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-amd64   ./cmd/midbox
	CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-arm64   ./cmd/midbox
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-windows-amd64.exe ./cmd/midbox

clean:
	rm -rf dist
	find internal/console/dist -mindepth 1 ! -name '.gitkeep' -delete
