# Binary output name
BINARY_NAME=jobqueue-server
DOCKER_IMAGE=jobqueue-server:latest

.PHONY: all run test lint build docker-build clean

all: test build

## run: Run the service locally with default configuration
run:
	go run ./cmd/server

## test: Run unit and integration tests with data race detector
test:
	go test -v -race -coverprofile=coverage.out -covermode=atomic ./...
	@echo "Coverage summary:"
	go tool cover -func=coverage.out

## lint: Run formatting check and static analysis
lint:
	@echo "Checking formatting with gofmt..."
	@test -z "$$(gofmt -s -l .)" || (echo "Unformatted files found: $$(gofmt -s -l .)" && exit 1)
	@echo "Running go vet..."
	go vet ./...
	@echo "Lint passed successfully."

## build: Compile statically linked binary
build:
	CGO_ENABLED=0 go build -ldflags="-s -w" -o bin/$(BINARY_NAME) ./cmd/server

## docker-build: Build Docker image using multi-stage Dockerfile
docker-build:
	docker build -t $(DOCKER_IMAGE) .

## clean: Remove build artifacts and coverage reports
clean:
	rm -rf bin/ coverage.out
