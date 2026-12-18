APP := midbox
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.version=$(VERSION)
DEV_ADDR ?= 127.0.0.1:20480
DEV_UI_PORT ?= 5173
DEV_RACE ?= 1
DEV_ARGS ?=

.PHONY: build-ui build run dev dev-api dev-ui test smoke smoke-svc bench check-size typecheck-ui harness install-hooks release clean

build-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	pnpm --dir web build

build: build-ui
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o dist/$(APP) ./cmd/midbox

run:
	go run ./cmd/midbox serve

dev-api:
	go run ./scripts/dev-reload.go --race=$(DEV_RACE) -- serve --debug --addr "$(DEV_ADDR)" $(DEV_ARGS)

dev-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	MIDBOX_API_URL="http://$(DEV_ADDR)" pnpm --dir web dev --port "$(DEV_UI_PORT)"

dev:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	@echo "Starting MidBox API hot-reload (http://$(DEV_ADDR)) + Vite HMR (http://127.0.0.1:$(DEV_UI_PORT))..."
	@sh -c 'trap "kill 0 2>/dev/null || true" INT TERM EXIT; \
		go run ./scripts/dev-reload.go --race=$(DEV_RACE) -- serve --debug --addr "$(DEV_ADDR)" $(DEV_ARGS) & \
		API_PID=$$!; \
		ready=0; \
		for _ in $$(seq 1 150); do \
			if curl -sf "http://$(DEV_ADDR)/api/health" >/dev/null 2>&1; then ready=1; break; fi; \
			if ! kill -0 "$$API_PID" 2>/dev/null; then echo "MidBox API exited before becoming ready." >&2; exit 1; fi; \
			sleep 0.2; \
		done; \
		if [ "$$ready" -ne 1 ]; then echo "Timed out waiting for MidBox API at http://$(DEV_ADDR)/api/health" >&2; exit 1; fi; \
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

check-size:
	go run ./scripts/check-filesize.go --max=800

typecheck-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	pnpm --dir web exec tsc --noEmit

harness: check-size
	go vet ./...
	$(MAKE) typecheck-ui

install-hooks:
	git config core.hooksPath .githooks && chmod +x .githooks/pre-commit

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
