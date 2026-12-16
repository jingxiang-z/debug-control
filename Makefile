.PHONY: all build proto generate manifests verify-generated clean test fmt vet install-tools install-protoc

# Pin exact versions for reproducible builds across machines
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN := go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)
SWAG_VERSION := v2.0.0-rc6
OAPI_CODEGEN_VERSION := v2.9.0
OPENAPI_SPEC := api/openapi/v1.yaml
OPENAPI_CLIENT := internal/openapi/v1/client.gen.go
CRD_DIR := charts/sreplane/crds
PROTOC_VERSION ?= 37.0
PROTOC_GEN_GO_VERSION ?= v1.36.12
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.2
GO_BIN_PATH := $(shell if [ -n "$$(go env GOBIN)" ]; then go env GOBIN; else printf "%s/bin" "$$(go env GOPATH)"; fi)

export PATH := $(GO_BIN_PATH):$(PATH)

# Default target
all: proto build

# Build all binaries
build:
	@echo "Building binaries..."
	@mkdir -p bin
	@go build -o bin/srectl ./cmd/srectl
	@go build -o bin/sred ./cmd/sred
	@go build -o bin/sreplane ./cmd/sreplane
	@echo "Build complete: bin/"

# Generate Kubernetes API helpers and CRDs from api/ without changing go.mod.
generate:
	@$(CONTROLLER_GEN) object paths="./api/..."

# Keep the resource plural and mark generated schemas explicitly.
manifests:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
		$(CONTROLLER_GEN) crd paths="./api/..." output:crd:dir="$$tmp"; \
		mkdir -p "$(CRD_DIR)"; \
		for file in "$$tmp"/sreplane.io_*.yaml; do \
			name=$${file##*/sreplane.io_}; \
			cp "$$file" "$(CRD_DIR)/$${name%.yaml}.generated.yaml"; \
		done

.PHONY: openapi sdk verify-openapi

# Swaggo applies @Produce to errors too. Pre-stream failures always return JSON.
openapi:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
		go run github.com/swaggo/swag/v2/cmd/swag@$(SWAG_VERSION) init \
			--v3.1 --parseInternal --outputTypes yaml -d internal/controlplane/httpapi -g server.go -o "$$tmp"; \
		mkdir -p "$(dir $(OPENAPI_SPEC))"; \
		awk '/^        "[0-9][0-9][0-9]":/ { failure = ($$1 ~ /^"[45]/) } failure { sub("text/event-stream:", "application/json:") } {print}' "$$tmp/swagger.yaml" > "$(OPENAPI_SPEC)"

sdk: openapi
	@mkdir -p "$(dir $(OPENAPI_CLIENT))"
	@go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@$(OAPI_CODEGEN_VERSION) \
		-generate types,client -package openapi -o "$(OPENAPI_CLIENT)" "$(OPENAPI_SPEC)"

verify-openapi:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
		$(MAKE) --no-print-directory sdk OPENAPI_SPEC="$$tmp/v1.yaml" OPENAPI_CLIENT="$$tmp/client.gen.go"; \
		diff -u "$(OPENAPI_SPEC)" "$$tmp/v1.yaml"; \
		diff -u "$(OPENAPI_CLIENT)" "$$tmp/client.gen.go"

verify-generated: verify-openapi
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
		$(CONTROLLER_GEN) object paths="./api/..." output:object:dir="$$tmp"; \
		diff -u api/v1/zz_generated.deepcopy.go "$$tmp/zz_generated.deepcopy.go"; \
		$(MAKE) --no-print-directory manifests CRD_DIR="$$tmp/crds"; \
		mkdir "$$tmp/checked-in"; \
		cp "$(CRD_DIR)"/*.generated.yaml "$$tmp/checked-in/"; \
		diff -ru "$$tmp/checked-in" "$$tmp/crds"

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
	@echo "SRE Plane Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  all            - Generate proto and build binaries (default)"
	@echo "  build          - Build all binaries"
	@echo "  dev-up         - Start Kind server, PostgreSQL and three Docker agents"
	@echo "  dev-down       - Stop development workloads, retaining data"
	@echo "  dev-api        - Forward the REST API to loopback (foreground)"
	@echo "  dev-env        - Refresh the local CLI token"
	@echo "  dev-reset      - Delete development cluster and agent volumes"
	@echo "  chart-test     - Check Helm chart rendering"
	@echo "  proto          - Generate Go code from .proto files"
	@echo "  generate       - Generate Kubernetes DeepCopy methods"
	@echo "  manifests      - Generate Kubernetes CRDs"
	@echo "  openapi        - Generate the REST API specification"
	@echo "  sdk            - Generate OpenAPI and the internal Go client"
	@echo "  verify-generated - Check Kubernetes and REST artifacts for drift"
	@echo "  install-tools  - Install Go proto plugins"
	@echo "  install-protoc - Install protoc compiler"
	@echo "  test           - Run tests"
	@echo "  fmt            - Format code"
	@echo "  vet            - Run go vet"
	@echo "  lint           - Run golangci-lint"
	@echo "  clean          - Remove build artifacts"
	@echo ""
	@echo "Required versions:"
	@echo "  controller-gen: $(CONTROLLER_GEN_VERSION)"
	@echo "  protoc: $(PROTOC_VERSION)"
	@echo "  protoc-gen-go: $(PROTOC_GEN_GO_VERSION)"
	@echo "  protoc-gen-go-grpc: $(PROTOC_GEN_GO_GRPC_VERSION)"

# Local Kind control plane and Docker Compose agents (Linux).
.PHONY: dev-up dev-api dev-down dev-reset dev-env dev-images chart-test

dev-up:
	@./scripts/dev.sh up

dev-api:
	@kubectl --kubeconfig .dev/kubeconfig -n sreplane-system port-forward --address 127.0.0.1 service/sreplane-http 8080:8080

dev-down:
	@./scripts/dev.sh down

dev-reset:
	@./scripts/dev.sh reset

dev-env:
	@./scripts/dev.sh env

dev-images:
	docker build --target sreplane -t sreplane:dev .
	docker build --target sred -t sred:dev .

# Requires Helm and Python 3 with PyYAML.
chart-test:
	@python3 scripts/test-chart.py
