package raid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
)

// GroupCheckpointEntry represents a single boundary checkpoint stored inside a GroupManifest.
type GroupCheckpointEntry struct {
	CheckpointID string             `json:"checkpoint_id"`
	StartPos     uint32             `json:"start_pos"`
	NTokens      uint32             `json:"n_tokens"`
	StoredAt     float64            `json:"stored_at"`
	Manifest     CheckpointManifest `json:"manifest"`
}

// GroupManifest is the KadDHT append-manifest stored at /group_index/<session_id>_<lastlayer>.
type GroupManifest struct {
	GroupKey    string                          `json:"group_key"`
	UpdatedAt   float64                         `json:"updated_at"`
	Checkpoints map[string]GroupCheckpointEntry `json:"checkpoints"`
}

// NewGroupManifest creates an empty GroupManifest.
func NewGroupManifest(groupKey string) *GroupManifest {
	return &GroupManifest{
		GroupKey:    groupKey,
		UpdatedAt:   float64(time.Now().UnixNano()) / 1e9,
		Checkpoints: make(map[string]GroupCheckpointEntry),
	}
}

// Marshal serializes the GroupManifest as JSON.
func (g *GroupManifest) Marshal() ([]byte, error) {
	if g == nil {
		return nil, errors.New("cannot marshal nil group manifest")
	}
	return json.Marshal(g)
}

// ParseGroupManifest decodes and validates a GroupManifest JSON payload.
func ParseGroupManifest(raw []byte) (*GroupManifest, error) {
	var g GroupManifest
	if err := json.Unmarshal(raw, &g); err != nil {
		return nil, fmt.Errorf("decode group manifest: %w", err)
	}
	if strings.TrimSpace(g.GroupKey) == "" {
		return nil, errors.New("group manifest missing group_key")
	}
	if g.Checkpoints == nil {
		g.Checkpoints = make(map[string]GroupCheckpointEntry)
	}
	return &g, nil
}

// Merge appends or replaces a checkpoint entry in the GroupManifest.
func (g *GroupManifest) Merge(entry GroupCheckpointEntry) {
	if g.Checkpoints == nil {
		g.Checkpoints = make(map[string]GroupCheckpointEntry)
	}
	g.Checkpoints[entry.CheckpointID] = entry
	g.UpdatedAt = float64(time.Now().UnixNano()) / 1e9
}

// GroupStoreOptions configures storing one boundary checkpoint into a group.
type GroupStoreOptions struct {
	GroupKey     string
	CheckpointID string
	StartPos     uint32
	NTokens      uint32
	K            int
	M            int
	PreferPeer   string
}

// RestoredCheckpoint holds one reconstructed boundary checkpoint ordered by StartPos.
type RestoredCheckpoint struct {
	CheckpointID string
	StartPos     uint32
	NTokens      uint32
	Payload      []byte
}

// StoreGroupCheckpoint RS-encodes and disperses a single checkpoint with ID
// "<group_key>_<checkpoint_id>" (so shards are "<group_key>_<checkpoint_id>_chunk_<i>"),
// then appends its manifest entry to /group_index/<group_key> in KadDHT.
func (c *Client) StoreGroupCheckpoint(ctx context.Context, payload []byte, opts GroupStoreOptions) (*GroupManifest, error) {
	groupKey := strings.TrimSpace(opts.GroupKey)
	cpID := strings.TrimSpace(opts.CheckpointID)
	if groupKey == "" || cpID == "" {
		return nil, errors.New("group_key and checkpoint_id are required")
	}
	if opts.K < 1 {
		opts.K = config.DefaultK
	}
	if opts.M < 1 {
		opts.M = config.DefaultM
	}

	fullID := groupKey + "_" + cpID
	manifest, err := c.StoreCheckpoint(ctx, payload, StoreOptions{
		CheckpointID: fullID,
		K:            opts.K,
		M:            opts.M,
		Serializer:   "raw",
		PreferPeer:   opts.PreferPeer,
		Metadata: map[string]any{
			"group_key":     groupKey,
			"checkpoint_id": cpID,
			"start_pos":     opts.StartPos,
			"n_tokens":      opts.NTokens,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("store group checkpoint %s: %w", fullID, err)
	}

	c.groupMu.Lock()
	defer c.groupMu.Unlock()

	existing, err := c.FetchGroupManifest(ctx, groupKey)
	if err != nil || existing == nil {
		existing = NewGroupManifest(groupKey)
	}
	existing.Merge(GroupCheckpointEntry{
		CheckpointID: cpID,
		StartPos:     opts.StartPos,
		NTokens:      opts.NTokens,
		StoredAt:     float64(time.Now().UnixNano()) / 1e9,
		Manifest:     *manifest,
	})

	raw, err := existing.Marshal()
	if err != nil {
		return nil, err
	}

	dhtCtx, cancel := context.WithTimeout(ctx, c.timeouts.DHT)
	defer cancel()
	if err := c.node.DHTPutValue(dhtCtx, p2p.GroupManifestDHTKey(groupKey), raw); err != nil {
		return nil, fmt.Errorf("publish group manifest %s: %w", groupKey, err)
	}
	return existing, nil
}

// FetchGroupManifest retrieves the append-manifest at /group_index/<group_key>.
func (c *Client) FetchGroupManifest(ctx context.Context, groupKey string) (*GroupManifest, error) {
	raw := c.fetchManifest(ctx, p2p.GroupManifestDHTKey(groupKey))
	if len(raw) == 0 {
		return nil, fmt.Errorf("group manifest %s not found in DHT", groupKey)
	}
	return ParseGroupManifest(raw)
}

// RestoreGroup fetches the append-manifest for groupKey, restores all checkpoints
// concurrently (up to 4 in flight, each using parallel first-k RS decoding),
// and returns them ordered by StartPos ascending.
func (c *Client) RestoreGroup(ctx context.Context, groupKey string) ([]RestoredCheckpoint, error) {
	gm, err := c.FetchGroupManifest(ctx, groupKey)
	if err != nil {
		return nil, fmt.Errorf("fetch group manifest %s: %w", groupKey, err)
	}
	if len(gm.Checkpoints) == 0 {
		return nil, fmt.Errorf("group manifest %s has no checkpoints", groupKey)
	}

	entries := make([]GroupCheckpointEntry, 0, len(gm.Checkpoints))
	for _, e := range gm.Checkpoints {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].StartPos != entries[j].StartPos {
			return entries[i].StartPos < entries[j].StartPos
		}
		if entries[i].StoredAt != entries[j].StoredAt {
			return entries[i].StoredAt < entries[j].StoredAt
		}
		return entries[i].CheckpointID < entries[j].CheckpointID
	})

	results := make([]RestoredCheckpoint, len(entries))
	errs := make([]error, len(entries))

	const maxWorkers = 4
	sem := make(chan struct{}, maxWorkers)
	var wg sync.WaitGroup
	for i, e := range entries {
		wg.Add(1)
		go func(idx int, entry GroupCheckpointEntry) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			data, _, err := c.RestoreCheckpoint(ctx, RestoreOptions{
				CheckpointID: entry.Manifest.CheckpointID,
				Serializer:   "raw",
			})
			if err != nil {
				errs[idx] = fmt.Errorf("restore checkpoint %s: %w", entry.Manifest.CheckpointID, err)
				return
			}
			results[idx] = RestoredCheckpoint{
				CheckpointID: entry.CheckpointID,
				StartPos:     entry.StartPos,
				NTokens:      entry.NTokens,
				Payload:      data,
			}
		}(i, e)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}
