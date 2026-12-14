VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio-labs/conduit-connector-http.version=${VERSION}'" -o conduit-connector-http cmd/connector/main.go

.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

# Integration tests of the splunk-hec preset against Splunk Enterprise in a
# container (amd64 image; slow to start under emulation).
SPLUNK_COMPOSE = docker compose -p conduit-http-splunk -f test/splunk/docker-compose.yml

.PHONY: test-splunk
test-splunk:
	$(SPLUNK_COMPOSE) up -d --wait --wait-timeout 600
	SPLUNK_HEC_URL=http://127.0.0.1:58088 SPLUNK_MGMT_URL=https://127.0.0.1:58089 SPLUNK_PASSWORD=conduit-hec-it \
		go test $(GOTEST_FLAGS) -race -count=1 -run '^TestSplunkIntegration' .

.PHONY: test-splunk-down
test-splunk-down:
	$(SPLUNK_COMPOSE) down -v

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
# internal/webhook, internal/delivery and internal/preset and requires the named tests to fail.
.PHONY: guardmut
guardmut:
	cd tools && go run ./guardmut -root .. -dirs internal/webhook,internal/delivery,internal/preset \
		-baseline ../.github/guardmut-baseline.txt -guards ../.github/guardmut-guards.txt -timeout 10m $(GUARDMUT_FLAGS)
