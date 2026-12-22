// Package raid defines checkpoint manifest types and scaffolds for Reed-Solomon
// dispersal and parallel first-k recovery over the P2P storage mesh.
package raid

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
	OriginalLength      int            `json:"original_length"`
	Serializer          string         `json:"serializer"`
	CreatedAt           float64        `json:"created_at"`
	UpdatedAt           float64        `json:"updated_at,omitempty"`
	CoordinatorEndpoint string         `json:"coordinator_endpoint,omitempty"`
	Metadata            map[string]any `json:"metadata,omitempty"`
	Chunks              []ChunkRecord  `json:"chunks"`
}
