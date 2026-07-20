.PHONY: test test-race cover integration

# Unit tests (in-memory fakes; no Redis/Postgres required)
test:
	go test ./... -count=1

# Race detector + coverage (primary CI command)
test-race:
	go test ./... -race -cover -count=1

cover:
	go test ./... -race -coverprofile=coverage.out -count=1
	go tool cover -func=coverage.out

# Optional: spin up dependencies for manual/integration checks
integration-deps:
	docker compose up -d
	@echo "Postgres on :5432, Redis on :6379 — then: go run ./cmd/server"

# Documented one-liner from the task brief:
#   go test ./... -race -cover
