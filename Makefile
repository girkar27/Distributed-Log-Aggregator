.PHONY: run-nats run-postgres run-ingestion run-worker run-api run-shipper setup

# Assumes you have NATS and Postgres installed locally
# NATS default: localhost:4222
# Postgres default: localhost:5432

DB_URL ?= postgres://postgres:password@localhost:5432/postgres?sslmode=disable
NATS_URL ?= nats://localhost:4222

setup:
	@echo "Setting up database..."
	# This requires psql to be in your PATH
	psql "$(DB_URL)" -f scripts/init.sql

run-nats:
	@echo "Starting NATS Server..."
	nats-server -js

run-ingestion:
	@echo "Starting Ingestion Service on :8080..."
	go run cmd/ingestion/main.go -port 8080 -nats $(NATS_URL)

run-worker:
	@echo "Starting Storage Worker..."
	go run cmd/worker/main.go -nats $(NATS_URL) -db "$(DB_URL)"

run-api:
	@echo "Starting Query API on :8081..."
	go run cmd/api/main.go -port 8081 -db "$(DB_URL)"

run-shipper:
	@echo "Starting Log Shipper..."
	go run cmd/shipper/main.go -ingestion-url http://localhost:8080

init-project:
	go mod download
