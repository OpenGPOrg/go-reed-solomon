# go-reed-solomon

Standalone pure-Go decentralized Reed-Solomon P2P passive storage engine built on `go-libp2p`.

## Architecture

- **Transport & NAT traversal:** Dual-stack QUIC (`/udp/<port>/quic-v1`) + TCP (`/tcp/<port>`) over IPv4 and IPv6, `quicreuse` + DCUtR hole punching, AutoNATv2, and Circuit Relay v2 fallback with raised circuit limits.
- **Discovery & manifest index:** `go-libp2p-kad-dht` in Server Mode (`/opengp` protocol prefix) with a custom `/storage_index/` manifest validator.
- **Erasure coding:** SIMD-accelerated pure-Go `github.com/klauspost/reedsolomon` with `(k, m)` sharding (default `4 + 2`).
- **Wire format:** Length-prefixed protobuf `RpcFrame` over `/opengp/storage/1.0.0` (schema in `proto/storage.proto`) plus `raw`, `tensor` (`TENS`), and `json` activation serializers compatible with the Python `reed-solomon` prototype.

## Prerequisites

- Go `1.26+`
- `protoc` (`protobuf-compiler`)
- `protoc-gen-go` (`go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`)

## Layout

```text
go-reed-solomon/
├── go.mod
├── Makefile
├── proto/
│   └── storage.proto
├── cmd/
│   └── rs-p2p/
│       └── main.go             # CLI: relay, seed, peer, store, restore, version
├── internal/
│   ├── config/                 # Ports, protocol IDs, relay limits, timeout defaults
│   ├── codec/                  # klauspost/reedsolomon (k, m) encode/decode
│   ├── serializer/             # raw / TENS / json framing
│   ├── storage/                # Atomic local disk chunk store
│   ├── proto/storagepb/        # Generated protobuf Go bindings
│   ├── p2p/                    # Framing, Ed25519 identity, DHT validator, Node scaffold
│   └── raid/                   # Manifest types & Coordinator/Client scaffolds
└── tests/                      # Integration & multi-node failover test suite
```

## Common Commands

```bash
make proto          # Regenerate internal/proto/storagepb/storage.pb.go
make build          # Build bin/rs-p2p
make vet            # Run go vet ./...
make test           # Run go test -race -v ./...
make tidy           # Run go mod tidy
make cross-compile  # Build static CGO_ENABLED=0 binaries for Linux/macOS/Windows
make clean          # Remove bin/
```

## CLI Subcommands

- `rs-p2p relay` — Circuit Relay v2 + Bootstrap daemon *(scaffold)*
- `rs-p2p seed` — KadDHT bootstrap seed + passive storage peer *(scaffold)*
- `rs-p2p peer` — Passive volunteer storage daemon *(scaffold)*
- `rs-p2p store` (alias `store-activation`) — RS-encode and store a file/checkpoint *(scaffold)*
- `rs-p2p restore` (alias `restore-activation`) — Retrieve and reconstruct a checkpoint from `k` shards *(scaffold)*
- `rs-p2p version` — Print version and commit metadata

## Roadmap

1. **Step 0 — WAN QUIC/DCUtR spike:** Verify direct hole punching and large (20 MB) direct + relayed transfers across real NATs/ISPs.
2. **Step 1 — Standalone CLI & chaos tests:** Complete `internal/p2p/node.go`, `internal/raid/coordinator.go`, CLI wiring, and multi-node dropout/failover tests.
3. **Step 2 — `OpenGP_DIS` side-process daemon:** Add a local IPC `daemon` mode so the C++ `OpenGP_DIS` engine can store/restore checkpoints directly.
