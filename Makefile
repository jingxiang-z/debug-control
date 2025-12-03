.PHONY: all build proto clean test fmt vet install-tools install-protoc

# Pin exact versions for reproducible builds across machines
PROTOC_VERSION ?= 33.1
PROTOC_GEN_GO_VERSION ?= v1.36.10
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.0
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
		proto/common/v1/*.proto \
		proto/agent/v1/*.proto \
		proto/api/v1/*.proto
	@echo "Proto generation complete"

# Install Go proto plugins
install-tools:
	@echo "Installing Go proto plugins..."
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	@echo "Tools installed. Run 'make install-protoc' to install protoc $(PROTOC_VERSION)"

# Install protoc to /usr/local/bin (requires sudo)
install-protoc:
	@echo "Installing protoc $(PROTOC_VERSION) to /usr/local/bin..."
	@curl -sLO https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-linux-x86_64.zip
	@sudo unzip -qo protoc-$(PROTOC_VERSION)-linux-x86_64.zip -d /usr/local bin/protoc
	@sudo unzip -qo protoc-$(PROTOC_VERSION)-linux-x86_64.zip -d /usr/local 'include/*'
	@rm protoc-$(PROTOC_VERSION)-linux-x86_64.zip
	@echo "protoc $(PROTOC_VERSION) installed to /usr/local/bin"
	@protoc --version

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
	@rm -rf bin/ pkg/proto/
	@go clean
	@echo "Clean complete"

# Show help
help:
	@echo "Debug Control Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  all            - Generate proto and build binaries (default)"
	@echo "  build          - Build all binaries"
	@echo "  proto          - Generate Go code from .proto files"
	@echo "  install-tools  - Install Go proto plugins"
	@echo "  install-protoc - Install protoc compiler"
	@echo "  test           - Run tests"
	@echo "  fmt            - Format code"
	@echo "  vet            - Run go vet"
	@echo "  lint           - Run golangci-lint"
	@echo "  clean          - Remove build artifacts"
	@echo ""
	@echo "Required versions:"
	@echo "  protoc: $(PROTOC_VERSION)"
	@echo "  protoc-gen-go: $(PROTOC_GEN_GO_VERSION)"
	@echo "  protoc-gen-go-grpc: $(PROTOC_GEN_GO_GRPC_VERSION)"
