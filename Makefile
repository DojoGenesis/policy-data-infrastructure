VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
COMMIT      ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
BUILD_TIME  ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
PKG         := github.com/DojoGenesis/policy-data-infrastructure/internal/version
LDFLAGS     := -X '$(PKG).Version=$(VERSION)' \
               -X '$(PKG).Commit=$(COMMIT)' \
               -X '$(PKG).Date=$(BUILD_TIME)'

BIN         := bin/pdi

.PHONY: build test test-short fmt-check lint clean migrate-up docker-up docker-down serve

## build: compile all packages
build:
	go build ./...

## bin/pdi: build the CLI binary with version ldflags
$(BIN):
	mkdir -p bin
	go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/pdi

## test: run full test suite with verbose output
test:
	go test ./... -v

## test-short: run tests skipping slow integration tests
test-short:
	go test ./... -short

## fmt-check: fail and list the files gofmt would change
fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

## lint: check gofmt, then run go vet across all packages
lint: fmt-check
	go vet ./...

## clean: remove compiled binary
clean:
	rm -f $(BIN)

## migrate-up: apply all pending database migrations
migrate-up:
	go run ./cmd/pdi migrate up

## docker-up: start Postgres + PostGIS via docker compose
docker-up:
	docker compose up -d

## docker-down: stop and remove docker compose containers
docker-down:
	docker compose down

## serve: run the HTTP API server
serve:
	go run ./cmd/pdi serve

## docker-build: build the production Docker image
docker-build:
	docker compose build

## deploy: start the Docker Compose stack, detached (production runs the native binary under systemd)
deploy:
	docker compose up -d

## deploy-logs: tail pdi service logs
deploy-logs:
	docker compose logs -f pdi

## backup: dump the Docker Compose PostgreSQL database (production uses deploy/backup-native.sh)
backup:
	bash deploy/backup.sh

# Default goal: build all packages
.DEFAULT_GOAL := build
