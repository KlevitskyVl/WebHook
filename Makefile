.PHONY: db-up db-down migrate-up migrate-down run vet

DATABASE_URL ?= postgres://webhook:webhook@localhost:5432/webhooks?sslmode=disable

db-up:
	docker compose up -d postgres

db-down:
	docker compose down

migrate-up:
	goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/dispatcher

vet:
	go vet ./...