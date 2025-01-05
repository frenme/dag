.PHONY: build run clean test docker-build docker-up docker-down

APP_NAME = goflowd
DOCKER_COMPOSE = docker-compose

build:
	go build -o bin/$(APP_NAME) ./cmd/goflowd

run: build
	./bin/$(APP_NAME)

run-dev:
	go run ./cmd/goflowd \
		-port=8080 \
		-workers=4 \
		-dags-dir=./examples \
		-db-host=localhost \
		-db-port=5432 \
		-db-user=goflow \
		-db-password=goflow123 \
		-db-name=goflow

clean:
	rm -rf bin/
	go clean

test:
	go test -v ./...

docker-build:
	$(DOCKER_COMPOSE) build

docker-up:
	$(DOCKER_COMPOSE) up -d

docker-down:
	$(DOCKER_COMPOSE) down

docker-logs:
	$(DOCKER_COMPOSE) logs -f

docker-restart: docker-down docker-up

deps:
	go mod download
	go mod tidy

lint:
	golangci-lint run

fmt:
	go fmt ./...

help:
	@echo "Available commands:"
	@echo "  build        - Build the application"
	@echo "  run          - Build and run the application"
	@echo "  run-dev      - Run in development mode with default settings"
	@echo "  clean        - Clean build artifacts"
	@echo "  test         - Run tests"
	@echo "  docker-build - Build Docker images"
	@echo "  docker-up    - Start services with Docker Compose"
	@echo "  docker-down  - Stop Docker Compose services"
	@echo "  docker-logs  - Show Docker Compose logs"
	@echo "  deps         - Download and tidy dependencies"
	@echo "  lint         - Run linter"
	@echo "  fmt          - Format code"