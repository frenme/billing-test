.PHONY: build run test clean docker-up docker-down

build:
	go build -o bin/account-service ./cmd/account-service
	go build -o bin/billing-service ./cmd/billing-service
	go build -o bin/query-service ./cmd/query-service

run-account:
	./bin/account-service

run-billing:
	./bin/billing-service

run-query:
	./bin/query-service

test:
	go test ./...

clean:
	rm -rf bin/

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-build:
	docker-compose build

logs:
	docker-compose logs -f

migrate:
	docker exec -i billing-system_postgres_1 psql -U postgres -d billing_system < migrations/001_create_events_table.sql
	docker exec -i billing-system_postgres_1 psql -U postgres -d billing_system < migrations/002_create_read_models.sql
	docker exec -i billing-system_postgres_1 psql -U postgres -d billing_system < migrations/003_create_idempotency_table.sql
	docker exec -i billing-system_postgres_1 psql -U postgres -d billing_system < migrations/004_create_audit_tables.sql