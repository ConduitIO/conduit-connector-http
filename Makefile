VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio-labs/conduit-connector-http.version=${VERSION}'" -o conduit-connector-http cmd/connector/main.go

.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

.PHONY: generate
generate:
	go generate ./...
	conn-sdk-cli readmegen -w

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy

.PHONY: lint
lint:
	golangci-lint run


GUARDMUT_FLAGS ?=

# Guard mutation gate (tools/guardmut): removes each `// guard:` marker in
# internal/webhook and internal/delivery and requires the named tests to fail.
.PHONY: guardmut
guardmut:
	cd tools && go run ./guardmut -root .. -dirs internal/webhook,internal/delivery \
		-baseline ../.github/guardmut-baseline.txt -guards ../.github/guardmut-guards.txt -timeout 10m $(GUARDMUT_FLAGS)
