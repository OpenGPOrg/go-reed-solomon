MODULE := github.com/OpenGPOrg/go-reed-solomon
BINARY := rs-p2p
BIN_DIR := bin
GOPATH := $(shell go env GOPATH)

.PHONY: proto build test vet tidy clean cross-compile

proto:
	PATH="$(GOPATH)/bin:$$PATH" protoc \
		--proto_path=proto \
		--go_out=. \
		--go_opt=module=$(MODULE) \
		proto/storage.proto

build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/$(BINARY) ./cmd/rs-p2p

test:
	go test -race -v ./...

vet:
	go vet ./...

tidy:
	go mod tidy

clean:
	rm -rf $(BIN_DIR)

cross-compile:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -o $(BIN_DIR)/$(BINARY)-linux-amd64 ./cmd/rs-p2p
	CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build -o $(BIN_DIR)/$(BINARY)-linux-arm64 ./cmd/rs-p2p
	CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build -o $(BIN_DIR)/$(BINARY)-darwin-arm64 ./cmd/rs-p2p
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o $(BIN_DIR)/$(BINARY)-windows-amd64.exe ./cmd/rs-p2p
