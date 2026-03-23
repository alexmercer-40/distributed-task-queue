.PHONY: build run test clean docker-up docker-down dev

# Build the application
build:
	go build -o bin/taskqueue ./cmd/server

# Run the application
run: build
	./bin/taskqueue

# Run in development mode with hot reload (requires air)
dev:
	air

# Run tests
test:
	go test -v ./...

# Clean build artifacts
clean:
	rm -rf bin/
	go clean

# Start all services with Docker
docker-up:
	docker-compose up -d

# Stop all services
docker-down:
	docker-compose down

# Start only dependencies (Redis + Postgres)
deps-up:
	docker-compose up -d redis postgres

# View logs
logs:
	docker-compose logs -f

# Run database migrations
migrate:
	psql $(DATABASE_URL) -f scripts/init.sql

# Download dependencies
deps:
	go mod download
	go mod tidy
