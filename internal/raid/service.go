package raid

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"

	"github.com/OpenGPOrg/go-reed-solomon/internal/codec"
	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
	"github.com/OpenGPOrg/go-reed-solomon/internal/storage"
)

// Service implements chunk storage RPCs and passive-layer RAID coordination over p2p.Node.
type Service struct {
	node     *p2p.Node
	store    *storage.DiskStorage
	timeouts config.Timeouts
	logger   *slog.Logger
}

// NewService constructs a Service bound to node and store.
func NewService(node *p2p.Node, store *storage.DiskStorage, timeouts config.Timeouts) *Service {
	nodeID := ""
	if store != nil {
		nodeID = store.NodeID()
	}
	return &Service{
		node:     node,
		store:    store,
		timeouts: withDefaultTimeouts(timeouts),
		logger:   slog.Default().With("component", "raid-service", "node_id", nodeID),
	}
}

// RegisterHandlers binds all 6 storage RPC handlers onto node.
func (s *Service) RegisterHandlers(node *p2p.Node) {
	s.node = node
	node.RegisterRPCHandler("StoreChunk", s.rpcStoreChunk)
	node.RegisterRPCHandler("GetChunk", s.rpcGetChunk)
	node.RegisterRPCHandler("HasChunk", s.rpcHasChunk)
	node.RegisterRPCHandler("DeleteChunk", s.rpcDeleteChunk)
	node.RegisterRPCHandler("GetHealth", s.rpcGetHealth)
	node.RegisterRPCHandler("StoreCheckpoint", s.rpcStoreCheckpoint)
	s.registerStreamHandlers(node)
}

func (s *Service) rpcStoreChunk(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.StoreChunkRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.StoreChunk(ctx, &req))
}

func (s *Service) rpcGetChunk(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.GetChunkRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.GetChunk(ctx, &req))
}

func (s *Service) rpcHasChunk(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.HasChunkRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.HasChunk(ctx, &req))
}

func (s *Service) rpcDeleteChunk(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.DeleteChunkRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.DeleteChunk(ctx, &req))
}

func (s *Service) rpcGetHealth(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.HealthRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.GetHealth(ctx, &req))
}

func (s *Service) rpcStoreCheckpoint(ctx context.Context, raw []byte) ([]byte, error) {
	var req storagepb.StoreCheckpointRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		return nil, &p2p.RPCError{Code: "INVALID_ARGUMENT", Message: err.Error()}
	}
	return proto.Marshal(s.StoreCheckpoint(ctx, &req))
}

// StoreChunk verifies the optional SHA-256 checksum and writes chunk bytes atomically.
func (s *Service) StoreChunk(ctx context.Context, req *storagepb.StoreChunkRequest) *storagepb.StoreChunkResponse {
	start := time.Now()
	meta := p2p.StreamMetaFromContext(ctx)
	if req.ChecksumSha256 != "" {
		sum := sha256Hex(req.Data)
		if sum != req.ChecksumSha256 {
			s.logger.Warn("checksum mismatch for chunk", "chunk_id", req.ChunkId, "got", sum, "want", req.ChecksumSha256)
			return &storagepb.StoreChunkResponse{
				Success:      false,
				ErrorMessage: "checksum verification failed",
			}
		}
	}

	written, err := s.store.WriteChunk(req.ChunkId, req.Data)
	if err != nil {
		s.logger.Error("failed writing chunk", "chunk_id", req.ChunkId, "err", err)
		return &storagepb.StoreChunkResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}
	}
	elapsed := time.Since(start)
	s.logger.Info("chunk received",
		"chunk_id", req.ChunkId,
		"bytes", written,
		"elapsed_ms", elapsed.Milliseconds(),
		"rate_mib_s", fmt.Sprintf("%.2f", transferRateMiB(written, elapsed)),
		"path", meta.Path,
		"remote", meta.Remote,
	)
	return &storagepb.StoreChunkResponse{
		Success:      true,
		BytesWritten: written,
	}
}

// GetChunk reads chunk bytes from disk and returns them with their SHA-256 digest.
func (s *Service) GetChunk(ctx context.Context, req *storagepb.GetChunkRequest) *storagepb.GetChunkResponse {
	start := time.Now()
	meta := p2p.StreamMetaFromContext(ctx)
	data, found, err := s.store.ReadChunk(req.ChunkId)
	if err != nil || !found {
		return &storagepb.GetChunkResponse{Found: false}
	}
	elapsed := time.Since(start)
	s.logger.Info("chunk sent",
		"chunk_id", req.ChunkId,
		"bytes", len(data),
		"elapsed_ms", elapsed.Milliseconds(),
		"rate_mib_s", fmt.Sprintf("%.2f", transferRateMiB(int64(len(data)), elapsed)),
		"path", meta.Path,
		"remote", meta.Remote,
	)
	return &storagepb.GetChunkResponse{
		Found:          true,
		Data:           data,
		ChecksumSha256: sha256Hex(data),
	}
}

// HasChunk checks whether chunkID exists locally and reports its byte size.
func (s *Service) HasChunk(_ context.Context, req *storagepb.HasChunkRequest) *storagepb.HasChunkResponse {
	exists, size, err := s.store.HasChunk(req.ChunkId)
	if err != nil {
		return &storagepb.HasChunkResponse{Exists: false}
	}
	return &storagepb.HasChunkResponse{
		Exists:    exists,
		SizeBytes: size,
	}
}

// DeleteChunk deletes chunkID from local disk storage.
func (s *Service) DeleteChunk(_ context.Context, req *storagepb.DeleteChunkRequest) *storagepb.DeleteChunkResponse {
	deleted, err := s.store.DeleteChunk(req.ChunkId)
	if err != nil {
		return &storagepb.DeleteChunkResponse{Success: false}
	}
	return &storagepb.DeleteChunkResponse{Success: deleted}
}

// GetHealth reports local storage status, chunk count, and free bytes.
func (s *Service) GetHealth(_ context.Context, _ *storagepb.HealthRequest) *storagepb.HealthResponse {
	stats, err := s.store.Stats()
	if err != nil {
		return &storagepb.HealthResponse{
			NodeId: s.store.NodeID(),
			Status: "error",
		}
	}
	return &storagepb.HealthResponse{
		NodeId:     stats.NodeID,
		Status:     "healthy",
		ChunkCount: int32(stats.ChunkCount),
		FreeBytes:  int64(stats.FreeBytes),
	}
}

// StoreCheckpoint encodes serialized_payload with Reed-Solomon (k, m), stores chunk #0
// locally, uploads chunks 1..k+m-1 to distinct peers ordered by XOR distance, and publishes
// the manifest to KadDHT under /storage_index/<checkpoint_id>.
func (s *Service) StoreCheckpoint(ctx context.Context, req *storagepb.StoreCheckpointRequest) *storagepb.StoreCheckpointResponse {
	if s.node == nil || s.node.Host() == nil {
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			ErrorMessage: "p2p node not attached or not running",
		}
	}

	k := int(req.K)
	if k == 0 {
		k = config.DefaultK
	}
	m := int(req.M)
	if m == 0 {
		m = config.DefaultM
	}

	rs, err := codec.New(k, m)
	if err != nil {
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}
	}

	meta := map[string]any{}
	if req.MetadataJson != "" {
		if err := json.Unmarshal([]byte(req.MetadataJson), &meta); err != nil {
			return &storagepb.StoreCheckpointResponse{
				Success:      false,
				ErrorMessage: fmt.Sprintf("invalid metadata_json: %v", err),
			}
		}
	}

	chkID := req.CheckpointId
	if chkID == "" {
		chkID = randomCheckpointID()
	}
	serName := req.SerializerName
	if serName == "" {
		serName = "raw"
	}

	shards, origLen, err := rs.Encode(req.SerializedPayload)
	if err != nil {
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: err.Error(),
		}
	}

	totalChunks := k + m
	neededRemote := totalChunks - 1

	remoteCandidates := s.selectRemoteCandidates(ctx, chkID, totalChunks, false)
	if len(remoteCandidates) < neededRemote {
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf(
				"insufficient passive peers available: need %d (1 local + %d remote), found %d",
				totalChunks, neededRemote, 1+len(remoteCandidates),
			),
		}
	}

	// ADR-2: Store chunk #0 locally on the receiving coordinator peer.
	chunk0 := shards[0]
	chunk0ID := fmt.Sprintf("%s_chunk_0", chkID)
	chunk0Sum := sha256Hex(chunk0)
	if _, err := s.store.WriteChunk(chunk0ID, chunk0); err != nil {
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("write local chunk %s: %v", chunk0ID, err),
		}
	}

	localAddrs := s.node.AllAddrs()
	localRecord := ChunkRecord{
		ChunkID:        chunk0ID,
		ChunkIndex:     0,
		ChunkType:      "data",
		ChecksumSHA256: chunk0Sum,
		SizeBytes:      int64(len(chunk0)),
		PeerID:         s.node.PeerID().String(),
		Addrs:          localAddrs,
		Endpoint:       s.node.PrimaryAddr(),
	}

	primary := remoteCandidates[:neededRemote]
	backupQueue := append([]peer.AddrInfo(nil), remoteCandidates[neededRemote:]...)
	seenPIDs := make(map[peer.ID]struct{}, len(remoteCandidates))
	for _, c := range remoteCandidates {
		seenPIDs[c.ID] = struct{}{}
	}

	var (
		queueMu      sync.Mutex
		discoverMu   sync.Mutex
		dhtRefreshed bool
	)

	nextBackup := func() (peer.AddrInfo, bool) {
		queueMu.Lock()
		if len(backupQueue) > 0 {
			cand := backupQueue[0]
			backupQueue = backupQueue[1:]
			queueMu.Unlock()
			return cand, true
		}
		queueMu.Unlock()

		discoverMu.Lock()
		defer discoverMu.Unlock()

		queueMu.Lock()
		if len(backupQueue) > 0 {
			cand := backupQueue[0]
			backupQueue = backupQueue[1:]
			queueMu.Unlock()
			return cand, true
		}
		if dhtRefreshed {
			queueMu.Unlock()
			return peer.AddrInfo{}, false
		}
		dhtRefreshed = true
		queueMu.Unlock()

		refreshed := s.selectRemoteCandidates(ctx, chkID, totalChunks, true)
		queueMu.Lock()
		defer queueMu.Unlock()
		for _, cand := range refreshed {
			if _, seen := seenPIDs[cand.ID]; seen {
				continue
			}
			seenPIDs[cand.ID] = struct{}{}
			backupQueue = append(backupQueue, cand)
		}
		if len(backupQueue) == 0 {
			return peer.AddrInfo{}, false
		}
		cand := backupQueue[0]
		backupQueue = backupQueue[1:]
		return cand, true
	}

	type uploadResult struct {
		ok     bool
		record ChunkRecord
		addrs  []multiaddr.Multiaddr
		pid    peer.ID
		errMsg string
	}

	results := make([]uploadResult, neededRemote)
	var wg sync.WaitGroup

	for i := 0; i < neededRemote; i++ {
		idx := i + 1
		chunkBytes := shards[idx]
		initial := primary[i]

		wg.Add(1)
		go func(slot, chunkIdx int, data []byte, cand peer.AddrInfo) {
			defer wg.Done()

			chunkType := "data"
			if chunkIdx >= k {
				chunkType = "parity"
			}
			chunkID := fmt.Sprintf("%s_chunk_%d", chkID, chunkIdx)
			checksum := sha256Hex(data)
			reqBytes, err := proto.Marshal(&storagepb.StoreChunkRequest{
				ChunkId:        chunkID,
				ChunkIndex:     int32(chunkIdx),
				Data:           data,
				ChecksumSha256: checksum,
			})
			if err != nil {
				results[slot] = uploadResult{errMsg: fmt.Sprintf("marshal StoreChunk: %v", err)}
				return
			}

			effTimeout := dynamicChunkTimeout(s.timeouts.StoreChunk, len(data))
			lastErr := "no candidate available"
			hasCand := true

			for hasCand {
				cctx, cancel := context.WithTimeout(ctx, effTimeout)
				rawResp, err := s.node.RPCCall(cctx, cand.ID, cand.Addrs, "StoreChunk", reqBytes)
				cancel()
				if err != nil {
					lastErr = err.Error()
					s.logger.Warn("failed uploading chunk", "chunk_id", chunkID, "peer", cand.ID.String(), "err", err)
					cand, hasCand = nextBackup()
					continue
				}

				var resp storagepb.StoreChunkResponse
				if err := proto.Unmarshal(rawResp, &resp); err != nil {
					lastErr = err.Error()
					cand, hasCand = nextBackup()
					continue
				}
				if !resp.Success {
					lastErr = resp.ErrorMessage
					if lastErr == "" {
						lastErr = "StoreChunk returned success=false"
					}
					s.logger.Warn("peer rejected chunk", "chunk_id", chunkID, "peer", cand.ID.String(), "err", lastErr)
					cand, hasCand = nextBackup()
					continue
				}

				addrStrings := formatAddrStrings(cand.Addrs, cand.ID)
				endpoint := cand.ID.String()
				if len(addrStrings) > 0 {
					endpoint = addrStrings[0]
				}
				results[slot] = uploadResult{
					ok: true,
					record: ChunkRecord{
						ChunkID:        chunkID,
						ChunkIndex:     chunkIdx,
						ChunkType:      chunkType,
						ChecksumSHA256: checksum,
						SizeBytes:      int64(len(data)),
						PeerID:         cand.ID.String(),
						Addrs:          addrStrings,
						Endpoint:       endpoint,
					},
					addrs: cand.Addrs,
					pid:   cand.ID,
				}
				return
			}

			results[slot] = uploadResult{errMsg: lastErr}
		}(i, idx, chunkBytes, initial)
	}
	wg.Wait()

	type uploadedRef struct {
		chunkID string
		pid     peer.ID
		addrs   []multiaddr.Multiaddr
	}

	records := make([]ChunkRecord, 0, totalChunks)
	records = append(records, localRecord)
	remoteRefs := make([]uploadedRef, 0, neededRemote)
	var firstErr string

	for _, r := range results {
		if r.ok {
			records = append(records, r.record)
			remoteRefs = append(remoteRefs, uploadedRef{chunkID: r.record.ChunkID, pid: r.pid, addrs: r.addrs})
		} else if firstErr == "" {
			firstErr = r.errMsg
		}
	}

	rollback := func() {
		_, _ = s.store.DeleteChunk(chunk0ID)
		for _, ref := range remoteRefs {
			reqBytes, err := proto.Marshal(&storagepb.DeleteChunkRequest{ChunkId: ref.chunkID})
			if err != nil {
				continue
			}
			dctx, cancel := context.WithTimeout(context.Background(), s.timeouts.DeleteChunk)
			_, _ = s.node.RPCCall(dctx, ref.pid, ref.addrs, "DeleteChunk", reqBytes)
			cancel()
		}
	}

	if firstErr != "" {
		rollback()
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("chunk dispersal failed: %s", firstErr),
		}
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].ChunkIndex < records[j].ChunkIndex
	})

	now := float64(time.Now().UnixNano()) / 1e9
	manifest := &CheckpointManifest{
		CheckpointID:        chkID,
		K:                   k,
		M:                   m,
		OriginalLength:      int64(origLen),
		Serializer:          serName,
		CreatedAt:           now,
		UpdatedAt:           now,
		CoordinatorPeerID:   s.node.PeerID().String(),
		CoordinatorEndpoint: s.node.PrimaryAddr(),
		Metadata:            meta,
		Chunks:              records,
	}

	manifestBytes, err := manifest.Marshal()
	if err != nil {
		rollback()
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("marshal manifest: %v", err),
		}
	}

	dhtCtx, cancelDHT := context.WithTimeout(ctx, s.timeouts.DHT)
	defer cancelDHT()
	if err := s.node.DHTPutValue(dhtCtx, p2p.ManifestDHTKey(chkID), manifestBytes); err != nil {
		rollback()
		return &storagepb.StoreCheckpointResponse{
			Success:      false,
			CheckpointId: chkID,
			ErrorMessage: fmt.Sprintf("publish manifest to DHT: %v", err),
		}
	}

	s.logger.Info("stored checkpoint", "checkpoint_id", chkID, "bytes", origLen, "peers", totalChunks)
	return &storagepb.StoreCheckpointResponse{
		Success:      true,
		CheckpointId: chkID,
		ManifestJson: string(manifestBytes),
	}
}

func (s *Service) selectRemoteCandidates(ctx context.Context, checkpointID string, totalChunks int, forceDHT bool) []peer.AddrInfo {
	selfID := s.node.PeerID()
	dedup := make(map[peer.ID]peer.AddrInfo)

	for _, pi := range s.node.KnownStoragePeers() {
		if pi.ID == "" || pi.ID == selfID {
			continue
		}
		if _, exists := dedup[pi.ID]; !exists {
			dedup[pi.ID] = pi
		}
	}

	neededRemote := totalChunks - 1
	if neededRemote < 1 {
		neededRemote = 1
	}

	if forceDHT || len(dedup) < neededRemote {
		dctx, cancel := context.WithTimeout(ctx, s.timeouts.DHT)
		discovered, err := s.node.DHTGetClosestPeers(dctx, checkpointID)
		if err == nil {
			for _, pid := range discovered {
				if pid == "" || pid == selfID {
					continue
				}
				if _, exists := dedup[pid]; exists {
					continue
				}
				if !s.node.IsStoragePeer(pid) {
					continue
				}
				ai := peer.AddrInfo{ID: pid, Addrs: s.node.Host().Peerstore().Addrs(pid)}
				if len(ai.Addrs) == 0 {
					fctx, fcancel := context.WithTimeout(dctx, s.timeouts.Connect)
					if found, ferr := s.node.DHTFindPeer(fctx, pid); ferr == nil {
						ai = found
					}
					fcancel()
				}
				if len(ai.Addrs) == 0 {
					continue
				}
				dedup[pid] = ai
			}
		}
		cancel()
	}

	candidates := make([]peer.AddrInfo, 0, len(dedup))
	for _, pi := range dedup {
		candidates = append(candidates, pi)
	}
	sortByXORDistance(candidates, checkpointID)
	return candidates
}

func sortByXORDistance(peers []peer.AddrInfo, target string) {
	targetHash := sha256.Sum256([]byte(target))
	sort.Slice(peers, func(i, j int) bool {
		di := xorDistance(sha256.Sum256([]byte(peers[i].ID.String())), targetHash)
		dj := xorDistance(sha256.Sum256([]byte(peers[j].ID.String())), targetHash)
		cmp := bytes.Compare(di[:], dj[:])
		if cmp != 0 {
			return cmp < 0
		}
		return peers[i].ID.String() < peers[j].ID.String()
	})
}

func xorDistance(a, b [32]byte) [32]byte {
	var out [32]byte
	for i := range out {
		out[i] = a[i] ^ b[i]
	}
	return out
}

func dynamicChunkTimeout(base time.Duration, payloadLen int) time.Duration {
	scaled := 30*time.Second + time.Duration(float64(payloadLen)/float64(128*1024)*float64(time.Second))
	if scaled > 300*time.Second {
		scaled = 300 * time.Second
	}
	if base > scaled {
		return base
	}
	return scaled
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func randomCheckpointID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "chk_" + hex.EncodeToString(b[:])
}

func formatAddrStrings(addrs []multiaddr.Multiaddr, pid peer.ID) []string {
	out := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	suffix := "/p2p/" + pid.String()
	for _, a := range addrs {
		if a == nil || p2p.IsWildcardAddr(a) {
			continue
		}
		s := a.String()
		if len(s) < len(suffix) || s[len(s)-len(suffix):] != suffix {
			s += suffix
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func withDefaultTimeouts(t config.Timeouts) config.Timeouts {
	def := config.DefaultTimeouts()
	if t.Startup <= 0 {
		t.Startup = def.Startup
	}
	if t.Connect <= 0 {
		t.Connect = def.Connect
	}
	if t.DHT <= 0 {
		t.DHT = def.DHT
	}
	if t.StoreChunk <= 0 {
		t.StoreChunk = def.StoreChunk
	}
	if t.StoreCheckpoint <= 0 {
		t.StoreCheckpoint = def.StoreCheckpoint
	}
	if t.GetChunk <= 0 {
		t.GetChunk = def.GetChunk
	}
	if t.Restore <= 0 {
		t.Restore = def.Restore
	}
	if t.DeleteChunk <= 0 {
		t.DeleteChunk = def.DeleteChunk
	}
	return t
}
