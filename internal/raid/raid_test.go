package raid

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/proto/storagepb"
	"github.com/OpenGPOrg/go-reed-solomon/internal/storage"
)

func TestManifestMarshalAndParse(t *testing.T) {
	want := &CheckpointManifest{
		CheckpointID:   "chk_unit_1",
		K:              4,
		M:              2,
		OriginalLength: 1234,
		Serializer:     "tensor",
		CreatedAt:      1000.5,
		UpdatedAt:      1001.5,
		Chunks: []ChunkRecord{
			{ChunkID: "chk_unit_1_chunk_0", ChunkIndex: 0, ChunkType: "data", ChecksumSHA256: "abc", SizeBytes: 309},
		},
	}

	raw, err := want.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := ParseManifest(raw)
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if got.CheckpointID != want.CheckpointID || got.K != want.K || got.M != want.M || len(got.Chunks) != 1 {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, want)
	}

	if _, err := ParseManifest([]byte(`{"checkpoint_id":"x","k":0,"m":2,"chunks":[]}`)); err == nil {
		t.Error("expected error for k=0")
	}
	if _, err := ParseManifest([]byte(`{"checkpoint_id":"","k":4,"m":2,"chunks":[]}`)); err == nil {
		t.Error("expected error for empty checkpoint_id")
	}
}

func TestXORDistanceDeterministicSorting(t *testing.T) {
	ids := []peer.ID{peer.ID("peer-a"), peer.ID("peer-b"), peer.ID("peer-c"), peer.ID("peer-d")}
	peers := make([]peer.AddrInfo, len(ids))
	for i, id := range ids {
		peers[i] = peer.AddrInfo{ID: id}
	}

	target := "chk_sort_target"
	sortByXORDistance(peers, target)

	targetHash := sha256.Sum256([]byte(target))
	for i := 1; i < len(peers); i++ {
		prev := xorDistance(sha256.Sum256([]byte(peers[i-1].ID.String())), targetHash)
		curr := xorDistance(sha256.Sum256([]byte(peers[i].ID.String())), targetHash)
		if bytes.Compare(prev[:], curr[:]) > 0 {
			t.Fatalf("peers not sorted by XOR distance at index %d", i)
		}
	}

	// Verify determinism regardless of initial order.
	rev := slices.Clone(peers)
	slices.Reverse(rev)
	sortByXORDistance(rev, target)
	for i := range peers {
		if rev[i].ID != peers[i].ID {
			t.Fatalf("non-deterministic sort at %d: got %s, want %s", i, rev[i].ID, peers[i].ID)
		}
	}
}

func TestServiceChunkHandlers(t *testing.T) {
	store, err := storage.NewDiskStorage(t.TempDir(), "svc-node")
	if err != nil {
		t.Fatalf("NewDiskStorage: %v", err)
	}
	svc := NewService(nil, store, config.DefaultTimeouts())
	ctx := context.Background()

	payload := []byte("raid-service-chunk-payload")
	goodSum := sha256Hex(payload)

	// Reject mismatched checksum.
	badResp := svc.StoreChunk(ctx, &storagepb.StoreChunkRequest{
		ChunkId:        "chk_0",
		ChunkIndex:     0,
		Data:           payload,
		ChecksumSha256: "deadbeef",
	})
	if badResp.Success {
		t.Fatal("expected StoreChunk with bad checksum to fail")
	}

	// Store valid chunk.
	okResp := svc.StoreChunk(ctx, &storagepb.StoreChunkRequest{
		ChunkId:        "chk_0",
		ChunkIndex:     0,
		Data:           payload,
		ChecksumSha256: goodSum,
	})
	if !okResp.Success || okResp.BytesWritten != int64(len(payload)) {
		t.Fatalf("unexpected StoreChunk response: %+v", okResp)
	}

	hasResp := svc.HasChunk(ctx, &storagepb.HasChunkRequest{ChunkId: "chk_0"})
	if !hasResp.Exists || hasResp.SizeBytes != int64(len(payload)) {
		t.Fatalf("unexpected HasChunk response: %+v", hasResp)
	}

	getResp := svc.GetChunk(ctx, &storagepb.GetChunkRequest{ChunkId: "chk_0"})
	if !getResp.Found || !bytes.Equal(getResp.Data, payload) || getResp.ChecksumSha256 != goodSum {
		t.Fatalf("unexpected GetChunk response: %+v", getResp)
	}

	health := svc.GetHealth(ctx, &storagepb.HealthRequest{})
	if health.Status != "healthy" || health.NodeId != "svc-node" || health.ChunkCount != 1 {
		t.Fatalf("unexpected HealthResponse: %+v", health)
	}

	delResp := svc.DeleteChunk(ctx, &storagepb.DeleteChunkRequest{ChunkId: "chk_0"})
	if !delResp.Success {
		t.Fatalf("unexpected DeleteChunk response: %+v", delResp)
	}
	if getAfter := svc.GetChunk(ctx, &storagepb.GetChunkRequest{ChunkId: "chk_0"}); getAfter.Found {
		t.Fatal("expected chunk to be deleted")
	}
}

func TestKnownPeersAtomicPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", knownPeersFilename)
	want := []string{
		"/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWDpJ7As7BWAwRMfu1VU2WCqNjvq387JEYKDBj4kx6nXTN",
	}
	if err := saveKnownPeersAtomic(path, want); err != nil {
		t.Fatalf("saveKnownPeersAtomic: %v", err)
	}
	got := loadKnownPeers(path)
	if !slices.Equal(got, want) {
		t.Fatalf("loadKnownPeers = %v, want %v", got, want)
	}
}
