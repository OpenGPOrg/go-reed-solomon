# go-reed-solomon

Standalone pure-Go decentralized Reed-Solomon P2P passive storage engine built on `go-libp2p`.

## Architecture

- **Transport & NAT traversal:** Dual-stack QUIC (`/udp/<port>/quic-v1`) + TCP (`/tcp/<port>`) over IPv4 and IPv6, `quicreuse` + DCUtR hole punching, AutoNATv2, and Circuit Relay v2 fallback with raised circuit limits (`4 GiB`, `1h`, `128` reservations, `256` circuits). TCP-only mode is selected automatically when `--psk` is configured (`go-libp2p` disables QUIC with private network protectors).
- **Discovery & manifest index:** `go-libp2p-kad-dht` in Server Mode (`/opengp` protocol prefix) with a custom `/storage_index/` manifest validator and relayed-connection (`WithAllowLimitedConn`) stream support.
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
│   ├── p2p/                    # Dual-stack go-libp2p host, Relay v2, KadDHT, PSK, framing
│   └── raid/                   # Storage RPC Service, PeerServer, parallel first-k Client
└── tests/                      # End-to-end multi-node, 8 MiB relay, and chaos tests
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

- `rs-p2p relay` — Circuit Relay v2 + Bootstrap daemon
- `rs-p2p seed` — KadDHT bootstrap seed + passive storage peer
- `rs-p2p peer` — Passive volunteer storage daemon
- `rs-p2p store` (alias `store-activation`) — RS-encode and store a file/checkpoint
- `rs-p2p restore` (alias `restore-activation`) — Retrieve and reconstruct a checkpoint from `k` shards
- `rs-p2p version` — Print version and commit metadata

## Localhost 6-Node Quickstart

```bash
make build

# Terminal 1: Seed node (copy its printed /ip4/127.0.0.1/udp/.../quic-v1/p2p/<SEED_ID> address)
./bin/rs-p2p seed --node-id seed --host 127.0.0.1 --port 4001

# Terminals 2–6: Volunteer storage peers (ports 4002..4006)
./bin/rs-p2p peer --node-id p1 --host 127.0.0.1 --port 4002 --seeds "$SEED_ADDR"
./bin/rs-p2p peer --node-id p2 --host 127.0.0.1 --port 4003 --seeds "$SEED_ADDR"
./bin/rs-p2p peer --node-id p3 --host 127.0.0.1 --port 4004 --seeds "$SEED_ADDR"
./bin/rs-p2p peer --node-id p4 --host 127.0.0.1 --port 4005 --seeds "$SEED_ADDR"
./bin/rs-p2p peer --node-id p5 --host 127.0.0.1 --port 4006 --seeds "$SEED_ADDR"

# Store and restore (tolerates any 2 peers offline with default k=4, m=2)
./bin/rs-p2p store --input ./sample.bin --checkpoint-id demo1 --serializer raw --seeds "$SEED_ADDR"
./bin/rs-p2p restore --checkpoint-id demo1 --serializer raw --seeds "$SEED_ADDR" --out ./restored.bin
```

## WAN Dual-Stack QUIC/TCP + Relay Quickstart

```bash
# On public VPS (open TCP+UDP 4001)
./bin/rs-p2p relay --advertise-host <PUBLIC_IP> --port 4001

# On seed & volunteer machines behind NAT/stateful firewalls (repeat --relays / --seeds as needed)
./bin/rs-p2p seed --node-id seed --port 4001 --relays "$RELAY_ADDR"
./bin/rs-p2p peer --node-id p1 --port 4001 --relays "$RELAY_ADDR" --seeds "$SEED_ADDR"

# Store and restore from any machine
./bin/rs-p2p store --input ./checkpoint.bin --checkpoint-id wan1 --serializer raw --relays "$RELAY_ADDR" --seeds "$SEED_ADDR"
./bin/rs-p2p restore --checkpoint-id wan1 --serializer raw --relays "$RELAY_ADDR" --seeds "$SEED_ADDR" --out ./restored.bin
```

## Roadmap

- [x] **Step 1 — Standalone CLI & chaos tests:** Dual-stack `go-libp2p` host, Relay v2, KadDHT, RAID service/client, CLI wiring, and multi-node dropout/corrupt-shard/8 MiB relayed tests.
- [ ] **Step 0 / WAN field verification:** Run `relay` + `seed` + `peer` across real NATs/ISPs to verify DCUtR hole punching and 20 MB direct + relayed transfers.
- [ ] **Step 2 — `OpenGP_DIS` side-process daemon:** Add a local IPC `daemon` mode so the C++ `OpenGP_DIS` engine can store/restore checkpoints directly.
