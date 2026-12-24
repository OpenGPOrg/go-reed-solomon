package raid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"

	"github.com/OpenGPOrg/go-reed-solomon/internal/codec"
	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
	"github.com/OpenGPOrg/go-reed-solomon/internal/serializer"
)

// ClientConfig configures a standalone RAID storage client (KadDHT Client Mode).
type ClientConfig struct {
	ClientID   string
	Host       string
	Port       int
	SeedAddrs    []string
	RelayAddrs   []string
	NoRelay      bool
	NoRelayMedia bool
	PSK          string
	Timeouts     config.Timeouts
}

// StoreOptions configures Reed-Solomon encoding and dispersal for a checkpoint.
type StoreOptions struct {
	CheckpointID string
	K            int
	M            int
	Serializer   string
	Metadata     map[string]any
	PreferPeer   string
	Progress     bool
}

// RestoreOptions configures parallel first-k shard recovery for a checkpoint.
type RestoreOptions struct {
	CheckpointID string
	Serializer   string
	Progress     bool
}

// Client handles client-side checkpoint dispersal and parallel first-k reconstruction.
type Client struct {
	node      *p2p.Node
	ownsNode  bool
	seedAddrs []string
	seedByID  map[peer.ID][]multiaddr.Multiaddr
	timeouts  config.Timeouts
	logger    *slog.Logger
	groupMu   sync.Mutex
}

// NewClient creates a go-libp2p RoleClient node and returns a ready Client.
func NewClient(ctx context.Context, cfg ClientConfig) (*Client, error) {
	cfg.Timeouts = withDefaultTimeouts(cfg.Timeouts)

	nodeCfg := p2p.DefaultNodeConfig(p2p.RoleClient)
	nodeCfg.NodeID = cfg.ClientID
	nodeCfg.ListenHost = cfg.Host
	nodeCfg.ListenPort = cfg.Port
	nodeCfg.SeedAddrs = cfg.SeedAddrs
	nodeCfg.RelayAddrs = cfg.RelayAddrs
	nodeCfg.NoRelay = cfg.NoRelay
	nodeCfg.NoRelayMedia = cfg.NoRelayMedia
	nodeCfg.PSK = cfg.PSK
	nodeCfg.Timeouts = cfg.Timeouts

	node, err := p2p.NewNode(ctx, nodeCfg)
	if err != nil {
		return nil, fmt.Errorf("start client p2p node: %w", err)
	}

	c := NewClientWithNode(node, cfg.SeedAddrs, cfg.Timeouts)
	c.ownsNode = true
	return c, nil
}

// NewClientWithNode wraps an existing p2p.Node in a Client without taking ownership.
func NewClientWithNode(node *p2p.Node, seedAddrs []string, timeouts config.Timeouts) *Client {
	seedByID := make(map[peer.ID][]multiaddr.Multiaddr)
	if infos, err := p2p.ParseAddrInfos(seedAddrs); err == nil {
		for _, info := range infos {
			seedByID[info.ID] = mergeUniqueAddrs(seedByID[info.ID], info.Addrs)
		}
	}
	return &Client{
		node:      node,
		ownsNode:  false,
		seedAddrs: append([]string(nil), seedAddrs...),
		seedByID:  seedByID,
		timeouts:  withDefaultTimeouts(timeouts),
		logger:    slog.Default().With("component", "raid-client"),
	}
}

// Close closes the underlying p2p.Node if owned by this Client.
func (c *Client) Close() error {
	if c == nil || !c.ownsNode || c.node == nil {
		return nil
	}
	return c.node.Close()
}

// Node returns the underlying p2p.Node.
func (c *Client) Node() *p2p.Node { return c.node }

// StoreCheckpoint serializes payload, delegates RS encoding + RAID dispersal to a
// passive coordinator peer (with failover across up to 3 coordinators), and returns the manifest.
func (c *Client) StoreCheckpoint(ctx context.Context, payload []byte, opts StoreOptions) (*CheckpointManifest, error) {
	k := opts.K
	if k == 0 {
		k = config.DefaultK
	}
	m := opts.M
	if m == 0 {
		m = config.DefaultM
	}
	if k < 1 || m < 1 || k+m > 256 {
		return nil, fmt.Errorf("invalid RS parameters k=%d, m=%d", k, m)
	}

	serName := opts.Serializer
	if serName == "" {
		serName = "tensor"
	}
	ser, err := serializer.Get(serName)
	if err != nil {
		return nil, err
	}

	serialized, err := ser.Serialize(payload, opts.Metadata)
	if err != nil {
		return nil, fmt.Errorf("serialize payload: %w", err)
	}

	meta := opts.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("marshal metadata: %w", err)
	}

	chkID := opts.CheckpointID
	if chkID == "" {
		chkID = randomCheckpointID()
	}

	reqBytes, err := proto.Marshal(&storagepb.StoreCheckpointRequest{
		CheckpointId:      chkID,
		SerializedPayload: serialized,
		K:                 int32(k),
		M:                 int32(m),
		SerializerName:    ser.Name(),
		MetadataJson:      string(metaJSON),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal StoreCheckpointRequest: %w", err)
	}

	rpcTimeout := dynamicStoreCheckpointTimeout(c.timeouts.StoreCheckpoint, len(serialized))
	tried := make(map[peer.ID]struct{})
	failedCoordinators := 0
	const maxCoordinators = 3
	lastErr := "no attempts executed"

	for _, forceDHT := range []bool{false, true} {
		if failedCoordinators >= maxCoordinators {
			break
		}
		prefer := ""
		if !forceDHT {
			prefer = opts.PreferPeer
		}
		candidates := c.selectCoordinatorCandidates(ctx, prefer, forceDHT)
		for _, cand := range candidates {
			if failedCoordinators >= maxCoordinators {
				break
			}
			if _, seen := tried[cand.ID]; seen {
				continue
			}
			tried[cand.ID] = struct{}{}

			callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
			rawResp, err := c.node.RPCCall(callCtx, cand.ID, cand.Addrs, "StoreCheckpoint", reqBytes)
			cancel()
			if err != nil {
				lastErr = err.Error()
				c.logger.Warn("passive coordinator unreachable", "checkpoint_id", chkID, "peer", cand.ID.String(), "err", err)
				continue
			}

			var resp storagepb.StoreCheckpointResponse
			if err := proto.Unmarshal(rawResp, &resp); err != nil {
				lastErr = err.Error()
				failedCoordinators++
				continue
			}
			if resp.Success {
				manifest, err := ParseManifest([]byte(resp.ManifestJson))
				if err != nil {
					return nil, fmt.Errorf("parse coordinator manifest response: %w", err)
				}
				c.logger.Info("checkpoint stored", "checkpoint_id", chkID, "coordinator", cand.ID.String(), "chunks", len(manifest.Chunks))
				return manifest, nil
			}

			failedCoordinators++
			lastErr = resp.ErrorMessage
			if lastErr == "" {
				lastErr = "StoreCheckpoint returned success=false"
			}
			c.logger.Warn("passive coordinator rejected checkpoint", "checkpoint_id", chkID, "peer", cand.ID.String(), "attempt", failedCoordinators, "err", lastErr)
		}
	}

	if len(tried) == 0 {
		return nil, errors.New("no passive storage peers available in DHT or seed list")
	}
	return nil, fmt.Errorf("failed storing checkpoint [%s] via passive peers (%d tried): %s", chkID, len(tried), lastErr)
}

// RestoreCheckpoint retrieves the manifest from KadDHT, races all shard holders in parallel,
// verifies SHA-256 checksums, and reconstructs the payload from the first k valid shards.
func (c *Client) RestoreCheckpoint(ctx context.Context, opts RestoreOptions) ([]byte, map[string]any, error) {
	if strings.TrimSpace(opts.CheckpointID) == "" {
		return nil, nil, errors.New("checkpoint_id is required")
	}

	dhtKey := p2p.ManifestDHTKey(opts.CheckpointID)
	rawManifest := c.fetchManifest(ctx, dhtKey)
	if len(rawManifest) == 0 {
		return nil, nil, fmt.Errorf("checkpoint manifest not found in DHT storage_index for id %q", opts.CheckpointID)
	}

	manifest, err := ParseManifest(rawManifest)
	if err != nil {
		return nil, nil, err
	}

	serName := opts.Serializer
	if serName == "" {
		serName = manifest.Serializer
	}
	if serName == "" {
		serName = "raw"
	}
	ser, err := serializer.Get(serName)
	if err != nil {
		return nil, nil, err
	}

	targets := make([]p2p.RPCTarget, 0, len(manifest.Chunks))
	targetMeta := make([]ChunkRecord, 0, len(manifest.Chunks))
	for _, chk := range manifest.Chunks {
		pidStr := strings.TrimSpace(chk.PeerID)
		if pidStr == "" && strings.HasPrefix(strings.TrimSpace(chk.Endpoint), "/") {
			if infos, err := p2p.ParseAddrInfos([]string{chk.Endpoint}); err == nil && len(infos) > 0 {
				pidStr = infos[0].ID.String()
			}
		}
		pid, err := peer.Decode(pidStr)
		if err != nil {
			c.logger.Warn("skipping chunk with invalid peer_id", "chunk_id", chk.ChunkID, "peer_id", pidStr, "err", err)
			continue
		}

		addrs := parseChunkAddrs(pid, chk.Addrs, chk.Endpoint)
		if seedAddrs := c.seedByID[pid]; len(seedAddrs) > 0 {
			addrs = mergeUniqueAddrs(addrs, seedAddrs)
		}

		reqBytes, err := proto.Marshal(&storagepb.GetChunkRequest{ChunkId: chk.ChunkID})
		if err != nil {
			continue
		}
		targets = append(targets, p2p.RPCTarget{
			PeerID:  pid,
			Addrs:   addrs,
			Payload: reqBytes,
		})
		targetMeta = append(targetMeta, chk)
	}

	type shardEntry struct {
		index int
		data  []byte
	}

	var seenMu sync.Mutex
	seenIdx := make(map[int]struct{}, manifest.K)

	overallCtx, cancelOverall := context.WithTimeout(ctx, c.timeouts.Restore)
	defer cancelOverall()

	perCall := c.timeouts.GetChunk
	if c.timeouts.Restore < perCall {
		perCall = c.timeouts.Restore
	}

	rawResults, err := c.node.RPCCallFirstK(
		overallCtx,
		targets,
		"GetChunk",
		manifest.K,
		perCall,
		func(idx int, respBytes []byte) (any, bool) {
			meta := targetMeta[idx]
			var resp storagepb.GetChunkResponse
			if err := proto.Unmarshal(respBytes, &resp); err != nil || !resp.Found {
				return nil, false
			}
			actualHash := sha256Hex(resp.Data)
			if actualHash != meta.ChecksumSHA256 {
				c.logger.Warn("corrupt chunk discarded", "chunk_id", meta.ChunkID, "peer", meta.PeerID, "got", actualHash, "want", meta.ChecksumSHA256)
				return nil, false
			}

			seenMu.Lock()
			if _, dup := seenIdx[meta.ChunkIndex]; dup {
				seenMu.Unlock()
				return nil, false
			}
			seenIdx[meta.ChunkIndex] = struct{}{}
			seenMu.Unlock()

			return shardEntry{index: meta.ChunkIndex, data: resp.Data}, true
		},
	)
	if err != nil {
		return nil, nil, err
	}
	if len(rawResults) < manifest.K {
		return nil, nil, fmt.Errorf(
			"failed to restore checkpoint [%s]: retrieved %d/%d chunks required for RS reconstruction",
			opts.CheckpointID, len(rawResults), manifest.K,
		)
	}

	blocks := make([][]byte, len(rawResults))
	indices := make([]int, len(rawResults))
	for i, item := range rawResults {
		se := item.(shardEntry)
		blocks[i] = se.data
		indices[i] = se.index
	}

	rs, err := codec.New(manifest.K, manifest.M)
	if err != nil {
		return nil, nil, err
	}
	reconstructed, err := rs.Decode(blocks, indices, int(manifest.OriginalLength))
	if err != nil {
		return nil, nil, fmt.Errorf("RS decode checkpoint [%s]: %w", opts.CheckpointID, err)
	}

	payload, meta, err := ser.Deserialize(reconstructed)
	if err != nil {
		return nil, nil, fmt.Errorf("deserialize checkpoint [%s]: %w", opts.CheckpointID, err)
	}
	return payload, meta, nil
}

func (c *Client) fetchManifest(ctx context.Context, dhtKey string) []byte {
	dhtCtx, cancel := context.WithTimeout(ctx, c.timeouts.DHT)
	raw, err := c.node.DHTGetValue(dhtCtx, dhtKey)
	cancel()
	if err == nil && len(raw) > 0 {
		return raw
	}

	// Reconnect to any disconnected seed addresses and retry once.
	reconnected := false
	for _, ep := range c.seedAddrs {
		cctx, ccancel := context.WithTimeout(ctx, c.timeouts.Connect)
		if _, cerr := c.node.ConnectPeer(cctx, ep); cerr == nil {
			reconnected = true
		}
		ccancel()
	}
	if reconnected {
		rctx, rcancel := context.WithTimeout(ctx, c.timeouts.DHT)
		raw, err = c.node.DHTGetValue(rctx, dhtKey)
		rcancel()
		if err == nil && len(raw) > 0 {
			return raw
		}
	}
	return nil
}

func (c *Client) selectCoordinatorCandidates(ctx context.Context, preferPeer string, forceDHT bool) []peer.AddrInfo {
	seen := make(map[peer.ID]struct{})
	var candidates []peer.AddrInfo

	knownMap := make(map[peer.ID][]multiaddr.Multiaddr)
	for _, pi := range c.node.KnownStoragePeers() {
		knownMap[pi.ID] = mergeUniqueAddrs(knownMap[pi.ID], pi.Addrs)
	}

	if pref := strings.TrimSpace(preferPeer); pref != "" {
		if strings.HasPrefix(pref, "/") {
			if infos, err := p2p.ParseAddrInfos([]string{pref}); err == nil && len(infos) > 0 {
				candidates = append(candidates, infos[0])
				seen[infos[0].ID] = struct{}{}
			}
		} else if pid, err := peer.Decode(pref); err == nil {
			addrs := mergeUniqueAddrs(knownMap[pid], c.seedByID[pid])
			candidates = append(candidates, peer.AddrInfo{ID: pid, Addrs: addrs})
			seen[pid] = struct{}{}
		}
	}

	var discovered []peer.ID
	if forceDHT || len(knownMap) < 2 {
		dctx, cancel := context.WithTimeout(ctx, c.timeouts.DHT)
		if peers, err := c.node.DHTGetClosestPeers(dctx, randomCheckpointID()); err == nil {
			discovered = peers
		}
		cancel()
	}

	var pool []peer.AddrInfo
	addPool := func(pid peer.ID, addrs []multiaddr.Multiaddr) {
		if pid == "" {
			return
		}
		if _, dup := seen[pid]; dup {
			return
		}
		seen[pid] = struct{}{}
		pool = append(pool, peer.AddrInfo{
			ID:    pid,
			Addrs: mergeUniqueAddrs(addrs, c.seedByID[pid]),
		})
	}

	for _, pid := range discovered {
		if addrs, ok := knownMap[pid]; ok {
			addPool(pid, addrs)
			continue
		}
		if c.node.IsStoragePeer(pid) {
			addPool(pid, c.node.Host().Peerstore().Addrs(pid))
		}
	}
	for pid, addrs := range knownMap {
		addPool(pid, addrs)
	}
	for pid, addrs := range c.seedByID {
		if c.node.IsStoragePeer(pid) || len(knownMap) == 0 {
			addPool(pid, addrs)
		}
	}

	rand.Shuffle(len(pool), func(i, j int) {
		pool[i], pool[j] = pool[j], pool[i]
	})
	return append(candidates, pool...)
}

func parseChunkAddrs(expectedPID peer.ID, rawAddrs []string, endpoint string) []multiaddr.Multiaddr {
	var all []string
	all = append(all, rawAddrs...)
	if strings.HasPrefix(strings.TrimSpace(endpoint), "/") {
		all = append(all, endpoint)
	}

	var out []multiaddr.Multiaddr
	seen := make(map[string]struct{}, len(all))
	for _, raw := range all {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		var maddr multiaddr.Multiaddr
		if strings.Contains(s, "/p2p/") {
			infos, err := p2p.ParseAddrInfos([]string{s})
			if err == nil && len(infos) > 0 && infos[0].ID == expectedPID && len(infos[0].Addrs) > 0 {
				for _, a := range infos[0].Addrs {
					if p2p.IsWildcardAddr(a) {
						continue
					}
					k := a.String()
					if _, dup := seen[k]; !dup {
						seen[k] = struct{}{}
						out = append(out, a)
					}
				}
				continue
			}
		}
		var err error
		maddr, err = multiaddr.NewMultiaddr(s)
		if err != nil || p2p.IsWildcardAddr(maddr) {
			continue
		}
		k := maddr.String()
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			out = append(out, maddr)
		}
	}
	return out
}

func mergeUniqueAddrs(a, b []multiaddr.Multiaddr) []multiaddr.Multiaddr {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]multiaddr.Multiaddr, 0, len(a)+len(b))
	for _, list := range [][]multiaddr.Multiaddr{a, b} {
		for _, addr := range list {
			if addr == nil || p2p.IsWildcardAddr(addr) {
				continue
			}
			k := addr.String()
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, addr)
		}
	}
	return out
}

func dynamicStoreCheckpointTimeout(base time.Duration, payloadLen int) time.Duration {
	scaled := 60*time.Second + time.Duration(float64(payloadLen)/float64(128*1024)*float64(time.Second))
	if scaled > 300*time.Second {
		scaled = 300 * time.Second
	}
	if base > scaled {
		return base
	}
	return scaled
}
