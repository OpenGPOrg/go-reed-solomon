// Package config defines protocol constants, limits, and timeout defaults for go-reed-solomon.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Reed-Solomon defaults.
const (
	DefaultK = 4 // Number of data shards.
	DefaultM = 2 // Number of parity shards (tolerates up to m missing nodes).
)

// libp2p and KadDHT protocol constants.
const (
	StorageProtocolID     = "/opengp/storage/1.0.0"
	DHTProtocolPrefix     = "/opengp"
	NamespaceStorageIndex = "storage_index"
	NamespaceGroupIndex   = "group_index"
)

// Wire framing limits.
const (
	MaxFrameBytes    = 64 * 1024 * 1024 // 64 MiB maximum serialized unary RpcFrame size.
	StreamFrameBytes = 4 * 1024 * 1024  // 4 MiB payload chunk per streaming RpcFrame.
	WriteChunkSize   = 256 * 1024       // 256 KiB write slices to avoid muxer stalls.
)

// DefaultDirectUpgradeWait is how long --no-relay-media waits for DCUtR hole punching
// to upgrade a relayed connection to a direct connection before failing.
const DefaultDirectUpgradeWait = 10 * time.Second

// Default listening ports.
const (
	DefaultP2PPort   = 4001
	DefaultRelayPort = 4001
)

// Circuit Relay v2 raised defaults (go-libp2p defaults are too small for multi-MB shards).
const (
	DefaultRelayMaxCircuitBytes = int64(4) * 1024 * 1024 * 1024 // 4 GiB per circuit.
	DefaultRelayMaxDuration     = time.Hour
	DefaultRelayMaxReservations = 128
	DefaultRelayMaxCircuits     = 256
	DefaultRelayReservationTTL  = time.Hour
)

// KadDHT maintenance intervals.
const (
	DHTRefreshInterval   = 60 * time.Second
	DHTRepublishInterval = 300 * time.Second
)

// Timeouts holds configurable operational deadlines for P2P, DHT, and storage RPCs.
type Timeouts struct {
	Startup         time.Duration
	Connect         time.Duration
	DHT             time.Duration
	StoreChunk      time.Duration
	StoreCheckpoint time.Duration
	GetChunk        time.Duration
	Restore         time.Duration
	DeleteChunk     time.Duration
}

// DefaultTimeouts returns the default timeouts, applying positive float-second
// overrides from RS_P2P_* environment variables when present.
func DefaultTimeouts() Timeouts {
	return Timeouts{
		Startup:         envDurationSeconds("RS_P2P_STARTUP_TIMEOUT_SEC", 30*time.Second),
		Connect:         envDurationSeconds("RS_P2P_CONNECT_TIMEOUT_SEC", 15*time.Second),
		DHT:             envDurationSeconds("RS_P2P_DHT_TIMEOUT_SEC", 20*time.Second),
		StoreChunk:      envDurationSeconds("RS_P2P_STORE_CHUNK_TIMEOUT_SEC", 30*time.Second),
		StoreCheckpoint: envDurationSeconds("RS_P2P_STORE_CHECKPOINT_TIMEOUT_SEC", 90*time.Second),
		GetChunk:        envDurationSeconds("RS_P2P_GET_CHUNK_TIMEOUT_SEC", 25*time.Second),
		Restore:         envDurationSeconds("RS_P2P_RESTORE_TIMEOUT_SEC", 45*time.Second),
		DeleteChunk:     envDurationSeconds("RS_P2P_DELETE_CHUNK_TIMEOUT_SEC", 10*time.Second),
	}
}

func envDurationSeconds(name string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	secs, err := strconv.ParseFloat(raw, 64)
	if err != nil || secs <= 0 {
		return fallback
	}
	return time.Duration(secs * float64(time.Second))
}
