// Package raid defines checkpoint manifest types, storage RPC handlers,
// passive peer server orchestration, and parallel Reed-Solomon client recovery.
package raid

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// ChunkRecord describes one Reed-Solomon shard stored on a passive volunteer peer.
type ChunkRecord struct {
	ChunkID        string   `json:"chunk_id"`
	ChunkIndex     int      `json:"chunk_index"`
	ChunkType      string   `json:"chunk_type"`
	ChecksumSHA256 string   `json:"checksum_sha256"`
	SizeBytes      int64    `json:"size_bytes"`
	PeerID         string   `json:"peer_id,omitempty"`
	Endpoint       string   `json:"endpoint,omitempty"`
	Addrs          []string `json:"addrs,omitempty"`
}

// CheckpointManifest matches the JSON schema validated under /storage_index/ in KadDHT.
type CheckpointManifest struct {
	CheckpointID        string         `json:"checkpoint_id"`
	K                   int            `json:"k"`
	M                   int            `json:"m"`
	OriginalLength      int64          `json:"original_length"`
	Serializer          string         `json:"serializer"`
	CreatedAt           float64        `json:"created_at"`
	UpdatedAt           float64        `json:"updated_at,omitempty"`
	CoordinatorPeerID   string         `json:"coordinator_peer_id,omitempty"`
	CoordinatorEndpoint string         `json:"coordinator_endpoint,omitempty"`
	Metadata            map[string]any `json:"metadata,omitempty"`
	Chunks              []ChunkRecord  `json:"chunks"`
}

// Marshal serializes the manifest as JSON bytes.
func (m *CheckpointManifest) Marshal() ([]byte, error) {
	if m == nil {
		return nil, errors.New("cannot marshal nil manifest")
	}
	return json.Marshal(m)
}

// ParseManifest decodes and validates required structural fields of a manifest JSON payload.
func ParseManifest(raw []byte) (*CheckpointManifest, error) {
	var m CheckpointManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("decode checkpoint manifest: %w", err)
	}
	if strings.TrimSpace(m.CheckpointID) == "" {
		return nil, errors.New("checkpoint manifest missing checkpoint_id")
	}
	if m.K < 1 || m.M < 1 {
		return nil, fmt.Errorf("checkpoint manifest has invalid RS params k=%d m=%d", m.K, m.M)
	}
	if m.OriginalLength < 0 {
		return nil, fmt.Errorf("checkpoint manifest has negative original_length %d", m.OriginalLength)
	}
	if m.Chunks == nil {
		return nil, errors.New("checkpoint manifest missing chunks array")
	}
	return &m, nil
}
