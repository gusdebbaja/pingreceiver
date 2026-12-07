# Standalone stand-in for contrib's Makefile.Common. After donation this file
# becomes the usual one-liner: include ../../Makefile.Common
MDATAGEN_VERSION ?= v0.166.0
TOOLS_DIR := $(CURDIR)/.tools
MDATAGEN := $(TOOLS_DIR)/mdatagen

.PHONY: all
all: generate fmt vet test

$(MDATAGEN):
	mkdir -p $(TOOLS_DIR)
	cd $(TOOLS_DIR) && [ -f go.mod ] || (cd $(TOOLS_DIR) && go mod init tools >/dev/null)
	cd $(TOOLS_DIR) && go get go.opentelemetry.io/collector/cmd/mdatagen@$(MDATAGEN_VERSION) && go build -o $(MDATAGEN) go.opentelemetry.io/collector/cmd/mdatagen

.PHONY: mdatagen
mdatagen: $(MDATAGEN)
	$(MDATAGEN) metadata.yaml

.PHONY: generate
generate:
	go generate ./...

.PHONY: fmt
fmt:
	gofmt -l -w .

.PHONY: vet
vet:
	go vet ./...
	GOOS=windows go vet ./...

.PHONY: test
test:
	go test -race -cover ./...

.PHONY: cover
cover:
	go test -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

.PHONY: update-golden
update-golden:
	go test ./internal/graph/ -update || true
	go test ./internal/graph/
