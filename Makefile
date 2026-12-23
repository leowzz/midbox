APP := midbox
VERSION ?= $(shell cat VERSION)
COMMIT ?= $(shell sha=$$(git rev-parse --short HEAD 2>/dev/null || echo unknown); if [ "$$sha" != "unknown" ] && [ -n "$$(git status --porcelain 2>/dev/null)" ]; then echo "$$sha-dirty"; else echo "$$sha"; fi)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildTime=$(BUILD_TIME)
DEV_ADDR ?= 127.0.0.1:20480
DEV_UI_PORT ?= 5173
DEV_RACE ?= 1
DEV_ARGS ?=

.PHONY: build-ui build run dev dev-api dev-ui test test-unit smoke smoke-embedded smoke-native smoke-svc bench check-size check-arch check-services check-cross typecheck-ui version-check harness install-hooks release release-binaries clean

build-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	pnpm --dir web build

build: build-ui
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o dist/$(APP) ./cmd/midbox

run:
	go run ./cmd/midbox serve

dev-api:
	@sh -c 'set -eu; \
		addr="$$(go run ./scripts/dev-reload.go --find-free-addr "$(DEV_ADDR)")"; \
		exec go run ./scripts/dev-reload.go --race=$(DEV_RACE) -- serve --debug --addr "$$addr" $(DEV_ARGS)'

dev-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	MIDBOX_API_URL="http://$(DEV_ADDR)" pnpm --dir web dev --port "$(DEV_UI_PORT)"

dev:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	@sh -c 'set -eu; \
		addr="$$(go run ./scripts/dev-reload.go --find-free-addr "$(DEV_ADDR)")"; \
		echo "Starting MidBox API hot-reload (http://$$addr) + Vite HMR (http://127.0.0.1:$(DEV_UI_PORT))..."; \
		trap "kill 0 2>/dev/null || true" INT TERM EXIT; \
		go run ./scripts/dev-reload.go --race=$(DEV_RACE) -- serve --debug --addr "$$addr" $(DEV_ARGS) & \
		API_PID=$$!; \
		ready=0; \
		for _ in $$(seq 1 150); do \
			if curl -sf "http://$$addr/api/health" >/dev/null 2>&1; then ready=1; break; fi; \
			if ! kill -0 "$$API_PID" 2>/dev/null; then echo "MidBox API exited before becoming ready." >&2; exit 1; fi; \
			sleep 0.2; \
		done; \
		if [ "$$ready" -ne 1 ]; then echo "Timed out waiting for MidBox API at http://$$addr/api/health" >&2; exit 1; fi; \
		MIDBOX_API_URL="http://$$addr" pnpm --dir web dev --port "$(DEV_UI_PORT)" & \
		wait'

test:
	go test -race -v ./...

test-unit:
	go test -race ./cmd/... ./internal/... ./scripts/...

smoke:
	go test -race -v -count=1 ./test/smoke/...

smoke-embedded:
	MIDBOX_EMBEDDED_ONLY=1 go test -race -v -count=1 ./test/smoke -skip 'TestSmokePostgres|TestSmokeMySQL|TestSmokeLiveKit'

smoke-native:
	MIDBOX_REQUIRE_NATIVE_PG=1 MIDBOX_REQUIRE_NATIVE_MYSQL=1 MIDBOX_REQUIRE_NATIVE_LIVEKIT=1 go test -race -v -count=1 ./test/smoke -run 'TestSmokePostgres|TestSmokeMySQL|TestSmokeLiveKit'

# Run a single middleware smoke suite: make smoke-svc SVC=Kafka
# (or: go test -race -v ./test/smoke -run TestSmokeKafka)
smoke-svc:
	go test -race -v -count=1 ./test/smoke -run "TestSmoke$(SVC)"

bench:
	go test -bench=. -benchmem ./internal/services/...

check-size:
	go run ./scripts/check-filesize.go --max=800

check-arch:
	go run ./scripts/check-arch.go

check-services:
	go run ./scripts/check-services.go

check-cross:
	@sh -c 'set -eu; tmp="$$(mktemp -d)"; trap "rm -rf \"$$tmp\"" EXIT; \
		pids=""; \
		for target in darwin/arm64 linux/amd64 windows/amd64; do \
			os="$${target%/*}"; arch="$${target#*/}"; \
			echo "[check-cross] CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build ./cmd/midbox"; \
			(CGO_ENABLED=0 GOOS="$$os" GOARCH="$$arch" go build -o "$$tmp/midbox-$$os-$$arch" ./cmd/midbox) & \
			pids="$$pids $$!"; \
		done; \
		status=0; \
		for pid in $$pids; do \
			wait "$$pid" || status=1; \
		done; \
		[ "$$status" -eq 0 ] || exit "$$status"; \
		echo "[check-cross] OK: darwin/arm64, linux/amd64, windows/amd64 compiled cleanly"'

typecheck-ui:
	@if [ ! -d web/node_modules ]; then pnpm --dir web install; fi
	pnpm --dir web exec tsc --noEmit

version-check:
	go run ./scripts/release.go version check

harness: version-check check-size check-arch check-services
	go vet ./...
	$(MAKE) check-cross
	$(MAKE) typecheck-ui

install-hooks:
	git config core.hooksPath .githooks && chmod +x .githooks/pre-commit

# Semantic release workflow (modeled after axonkey):
#   make release              -> bump patch (or promote prerelease to stable), commit & tag
#   make release V=0.2.0      -> release explicit version v0.2.0
#   make release RC=1         -> release next patch RC (e.g. v0.1.1-rc.1)
#   make release V=0.2.0 RC=1 -> release v0.2.0-rc.1
release:
	go run ./scripts/release.go release --v "$(V)" --rc "$(RC)"

release-binaries: build-ui version-check
	go run ./scripts/release.go package --version "$(VERSION)" --out dist

clean:
	rm -rf dist
	find internal/console/dist -mindepth 1 ! -name '.gitkeep' -delete
