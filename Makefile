GO_TOOLCHAIN ?= go1.26.11
BIN_DIR ?= ./bin

.PHONY: build
build:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go build -v ./...

.PHONY: tools
tools:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go install golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@v0.53.0
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go install golang.org/x/tools/cmd/goimports@v0.53.0

.PHONY: clean
clean:
	rm -rf $(BIN_DIR)

.PHONY: linter
linter: tools
	fieldalignment -fix ./...
	GOTOOLCHAIN=$(GO_TOOLCHAIN) golangci-lint run -c .golangci.yml --timeout=5m -v --fix

.PHONY: lint
lint: tools
	GOTOOLCHAIN=$(GO_TOOLCHAIN) golangci-lint run -c .golangci.yml --timeout=5m -v

.PHONY: test
test:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go test -v ./...

.PHONY: bench
bench:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go test ./... -bench . -benchmem

.PHONY: build-example
build-example:
	mkdir -p $(BIN_DIR)
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go build -o $(BIN_DIR)/example-simple ./example/simple/main.go

.PHONY: compose
compose:
	docker compose up --wait --build --force-recreate --remove-orphans

.PHONY: tidy
tidy:
	GOTOOLCHAIN=$(GO_TOOLCHAIN) go mod tidy
	cd example/simple && GOTOOLCHAIN=$(GO_TOOLCHAIN) go mod tidy && cd ../..

.PHONY: fmt
fmt: tools
	@echo "Formatting Go files..."
	find . -type f -name '*.go' ! -name '*.gomock.go' -print0 | xargs -0 goimports -w -l -local github.com/Trendyol/go-dcp-cassandra

