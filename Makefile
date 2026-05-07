.PHONY: build run wire tidy clean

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
