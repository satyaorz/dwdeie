.PHONY: build test up down migrate run-api run-worker run-mock

build:
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker
	go build -o bin/mockreceiver ./cmd/mockreceiver

test:
	go test -race -v ./...

up:
	docker compose up -d

down:
	docker compose down

migrate:
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U webhook -d webhook_engine < migrations/001_init.sql

run-api:
	ALLOW_PRIVATE_URLS=true go run ./cmd/api

run-worker:
	ALLOW_PRIVATE_URLS=true go run ./cmd/worker

run-mock:
	go run ./cmd/mockreceiver -addr :9090 -fail-500-rate 0.2 -fail-429-rate 0.1 -min-delay 10ms -max-delay 150ms
