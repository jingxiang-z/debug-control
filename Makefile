.PHONY: all build proto clean test fmt vet install-tools

PROTOC_GEN_GO_VERSION ?= v1.34.1
PROTOC_GEN_GO_GRPC_VERSION ?= v1.4.0
GO_BIN_PATH := $(shell if [ -n "$$(go env GOBIN)" ]; then go env GOBIN; else printf "%s/bin" "$$(go env GOPATH)"; fi)

export PATH := $(GO_BIN_PATH):$(PATH)

# Default target
all: proto build

# Build all binaries
build:
	@echo "Building binaries..."
	@mkdir -p bin
	@go build -o bin/debugctl ./cmd/debugctl
	@go build -o bin/debugd ./cmd/debugd
	@go build -o bin/debugcontrol ./cmd/debugcontrol
	@echo "Build complete: bin/"

# Generate protobuf code
proto:
	@echo "Generating protobuf code..."
	@rm -rf pkg/proto
	@mkdir -p pkg/proto
	@protoc -I proto \
		--go_out=pkg/proto --go_opt=paths=source_relative \
		--go-grpc_out=pkg/proto --go-grpc_opt=paths=source_relative \
		proto/common/v1/*.proto
	@protoc -I proto \
		--go_out=pkg/proto --go_opt=paths=source_relative \
		--go-grpc_out=pkg/proto --go-grpc_opt=paths=source_relative \
		proto/agent/v1/*.proto
	@protoc -I proto \
		--go_out=pkg/proto --go_opt=paths=source_relative \
		--go-grpc_out=pkg/proto --go-grpc_opt=paths=source_relative \
		proto/api/v1/*.proto
	@echo "Proto generation complete"

# Install required tools
install-tools:
	@echo "Installing required tools..."
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	@echo "Tools installed"

# Run tests
test:
	@go test -race -cover ./...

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
