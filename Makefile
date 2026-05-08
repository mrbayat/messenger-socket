.PHONY: build run wire tidy clean proto proto-tools

# Use the corporate Nexus mirror first, fall back to the public Go proxy, then
# direct VCS — matches how this repo is built in CI and on developer laptops.
GOPROXY ?= https://nexus.oracium.ir/repository/go-group,https://proxy.golang.org,direct
export GOPROXY

BIN_DIR := bin
BIN     := $(BIN_DIR)/gateway

build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN) ./cmd/gateway

run:
	go run ./cmd/gateway

wire:
	go run github.com/google/wire/cmd/wire@v0.7.0 ./cmd/gateway/

tidy:
	go mod tidy

clean:
	rm -rf $(BIN_DIR)

# proto-tools installs the Go protobuf plugins under $GOBIN. Run once per
# developer machine. `protoc` itself must be installed via the OS package
# manager (e.g. `brew install protobuf`).
proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# proto regenerates every gRPC stub from proto/. Output lands beside the
# proto package path (paths=source_relative) under
# internal/infrastructure/grpc/gen/. Re-running is safe — output files
# are fully regenerated.
PROTO_OUT := internal/infrastructure/grpc/gen
proto:
	@mkdir -p $(PROTO_OUT)
	protoc \
	  --go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
	  --go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
	  -I proto \
	  $$(find proto -name '*.proto')
