.PHONY: all build proto clean test fmt vet install-tools

# Default target
all: proto build

# Build all binaries
build:
	@echo "Building binaries..."
	@mkdir -p bin
	@go build -o bin/debugctl ./cmd/debugctl
	@go build -o bin/debugd ./cmd/debugd
	@go build -o bin/debug-control ./cmd/debug-control
	@echo "Build complete: bin/"

# Generate protobuf code
proto:
	@echo "Generating protobuf code..."
	@mkdir -p pkg/proto
	@protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/common/v1/*.proto
	@protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/agent/v1/*.proto
	@protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/api/v1/*.proto
	@echo "Proto generation complete"

# Install required tools
install-tools:
	@echo "Installing required tools..."
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	@echo "Tools installed"

# Run tests
test:
	@go test -v -race ./...

# Format code
fmt:
	@go fmt ./...

# Run go vet
vet:
	@go vet ./...

# Lint code (requires golangci-lint)
lint:
	@golangci-lint run ./...

# Clean build artifacts
clean:
	@echo "Cleaning..."
	@rm -rf bin/
	@rm -rf pkg/proto/
	@go clean
	@echo "Clean complete"

# Show help
help:
	@echo "Debug Control Makefile targets:"
	@echo "  all           - Generate proto and build all binaries (default)"
	@echo "  build         - Build all binaries to bin/"
	@echo "  proto         - Generate Go code from protobuf definitions"
	@echo "  install-tools - Install required protoc plugins"
	@echo "  test          - Run all tests"
	@echo "  fmt           - Format Go code"
	@echo "  vet           - Run go vet"
	@echo "  lint          - Run golangci-lint (if installed)"
	@echo "  clean         - Remove build artifacts"
	@echo "  help          - Show this help message"
