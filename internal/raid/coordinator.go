package raid

import (
	"context"
	"errors"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/storage"
)

// ErrNotImplemented is returned by scaffolded RAID coordinator/client methods pending Step 1.
var ErrNotImplemented = errors.New("raid coordinator not yet implemented")

// StoreOptions configures Reed-Solomon encoding and dispersal for a checkpoint.
type StoreOptions struct {
	CheckpointID string
	K            int
	M            int
	Serializer   string
	Metadata     map[string]any
}

// RestoreOptions configures parallel first-k shard recovery for a checkpoint.
type RestoreOptions struct {
	CheckpointID string
	Serializer   string
}

// Coordinator handles server-side chunk storage RPCs and passive-layer RAID dispersal.
type Coordinator struct {
	Node     *p2p.Node
	Store    *storage.DiskStorage
	Timeouts config.Timeouts
}

// Client handles client-side checkpoint dispersal and parallel first-k reconstruction.
type Client struct {
	Node     *p2p.Node
	Timeouts config.Timeouts
}

// StoreCheckpoint encodes payload into (k, m) shards, disperses them across peers,
// and publishes the manifest to KadDHT under /storage_index/<checkpoint_id>.
func (c *Coordinator) StoreCheckpoint(_ context.Context, _ []byte, _ StoreOptions) (*CheckpointManifest, error) {
	return nil, ErrNotImplemented
}

// RestoreCheckpoint retrieves the manifest from KadDHT, races all shard holders in parallel,
// and reconstructs the original payload from the first k valid shards.
func (c *Client) RestoreCheckpoint(_ context.Context, _ RestoreOptions) ([]byte, map[string]any, error) {
	return nil, nil, ErrNotImplemented
}
