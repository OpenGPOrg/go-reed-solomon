package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
	"github.com/OpenGPOrg/go-reed-solomon/internal/raid"
)

func testTimeouts() config.Timeouts {
	return config.Timeouts{
		Startup:         10 * time.Second,
		Connect:         5 * time.Second,
		DHT:             10 * time.Second,
		StoreChunk:      15 * time.Second,
		StoreCheckpoint: 30 * time.Second,
		GetChunk:        15 * time.Second,
		Restore:         30 * time.Second,
		DeleteChunk:     5 * time.Second,
	}
}

func startTestCluster(t *testing.T, count int, relayAddrs []string) []*raid.PeerServer {
	t.Helper()
	ctx := context.Background()
	timeouts := testTimeouts()

	servers := make([]*raid.PeerServer, count)
	var seedAddrs []string

	for i := 0; i < count; i++ {
		role := p2p.RolePeer
		if i == 0 {
			role = p2p.RoleSeed
		}
		nodeID := fmt.Sprintf("node-%d", i)
		srv, err := raid.NewPeerServer(raid.PeerServerConfig{
			NodeID:          nodeID,
			Role:            role,
			Host:            "127.0.0.1",
			Port:            0,
			StorageDir:      filepath.Join(t.TempDir(), nodeID),
			SeedAddrs:       seedAddrs,
			RelayAddrs:      relayAddrs,
			RefreshInterval: 30 * time.Second,
			Timeouts:        timeouts,
		})
		if err != nil {
			t.Fatalf("NewPeerServer(%s): %v", nodeID, err)
		}
		if err := srv.Start(ctx); err != nil {
			t.Fatalf("Start(%s): %v", nodeID, err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		servers[i] = srv
		if i == 0 {
			seedAddrs = srv.ListenAddrs()
		}
	}

	// Wait for the seed to observe all peer storage nodes via Identify/DHT.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if len(servers[0].Node().KnownStoragePeers()) >= count-1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(servers[0].Node().KnownStoragePeers()); got < count-1 {
		t.Fatalf("cluster convergence failed: seed sees %d storage peers, want %d", got, count-1)
	}
	return servers
}

func startTestClient(t *testing.T, seedAddrs, relayAddrs []string) *raid.Client {
	t.Helper()
	cli, err := raid.NewClient(context.Background(), raid.ClientConfig{
		ClientID:   "test-client",
		Host:       "127.0.0.1",
		Port:       0,
		SeedAddrs:  seedAddrs,
		RelayAddrs: relayAddrs,
		Timeouts:   testTimeouts(),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func TestMultiNodeStoreRestoreAndTwoNodeFailover(t *testing.T) {
	servers := startTestCluster(t, 6, nil)
	byPID := make(map[string]*raid.PeerServer, len(servers))
	for _, s := range servers {
		byPID[s.PeerID().String()] = s
	}

	cli := startTestClient(t, servers[0].ListenAddrs(), nil)

	payload := make([]byte, 256*1024+77)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	ctx := context.Background()
	manifest, err := cli.StoreCheckpoint(ctx, payload, raid.StoreOptions{
		CheckpointID: "chk_failover_2",
		K:            4,
		M:            2,
		Serializer:   "tensor",
		Metadata:     map[string]any{"layer_index": float64(7), "tag": "failover"},
	})
	if err != nil {
		t.Fatalf("StoreCheckpoint: %v", err)
	}
	if len(manifest.Chunks) != 6 {
		t.Fatalf("expected 6 chunks, got %d", len(manifest.Chunks))
	}

	// Deterministically shut down 2 actual shard holders (non-seed if possible).
	killed := 0
	for _, chk := range manifest.Chunks {
		if killed == 2 {
			break
		}
		srv := byPID[chk.PeerID]
		if srv == nil || srv == servers[0] {
			continue
		}
		_ = srv.Close()
		delete(byPID, chk.PeerID)
		killed++
	}
	if killed != 2 {
		t.Fatalf("expected to kill 2 shard holders, killed %d", killed)
	}

	restored, meta, err := cli.RestoreCheckpoint(ctx, raid.RestoreOptions{
		CheckpointID: manifest.CheckpointID,
		Serializer:   "tensor",
	})
	if err != nil {
		t.Fatalf("RestoreCheckpoint after 2-node loss: %v", err)
	}
	if !bytes.Equal(restored, payload) {
		t.Fatalf("restored payload mismatch: got %d bytes, want %d", len(restored), len(payload))
	}
	if meta["tag"] != "failover" || meta["layer_index"] != float64(7) {
		t.Fatalf("unexpected metadata: %#v", meta)
	}
}

func TestLargePayloadDirectAndRelayed(t *testing.T) {
	ctx := context.Background()

	relayCfg := p2p.DefaultNodeConfig(p2p.RoleRelay)
	relayCfg.NodeID = "test-relay"
	relayCfg.ListenHost = "127.0.0.1"
	relayCfg.ListenPort = 0
	relayCfg.Timeouts = testTimeouts()
	relayNode, err := p2p.NewNode(ctx, relayCfg)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	t.Cleanup(func() { _ = relayNode.Close() })

	servers := startTestCluster(t, 6, relayNode.ListenAddrs())
	byPID := make(map[string]*raid.PeerServer, len(servers))
	for _, s := range servers {
		if len(s.RelayedAddrs()) == 0 {
			t.Fatalf("expected peer %s to hold a relay reservation", s.PeerID())
		}
		byPID[s.PeerID().String()] = s
	}

	directCli := startTestClient(t, servers[0].ListenAddrs(), nil)

	// 8 MiB random payload -> ~2 MiB per shard across 4 data + 2 parity peers.
	payload := make([]byte, 8*1024*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	manifest, err := directCli.StoreCheckpoint(ctx, payload, raid.StoreOptions{
		CheckpointID: "chk_large_8mb",
		K:            4,
		M:            2,
		Serializer:   "raw",
		Metadata:     map[string]any{"size": float64(len(payload))},
	})
	if err != nil {
		t.Fatalf("StoreCheckpoint 8 MiB: %v", err)
	}

	// Kill 2 shard holders and verify direct 8 MiB recovery.
	killedPIDs := make(map[string]bool)
	for _, chk := range manifest.Chunks {
		if len(killedPIDs) == 2 {
			break
		}
		srv := byPID[chk.PeerID]
		if srv == nil || srv == servers[0] {
			continue
		}
		_ = srv.Close()
		killedPIDs[chk.PeerID] = true
	}
	if len(killedPIDs) != 2 {
		t.Fatalf("expected to kill 2 shard holders, killed %d", len(killedPIDs))
	}

	restoredDirect, meta, err := directCli.RestoreCheckpoint(ctx, raid.RestoreOptions{
		CheckpointID: manifest.CheckpointID,
		Serializer:   "raw",
	})
	if err != nil {
		t.Fatalf("direct RestoreCheckpoint 8 MiB: %v", err)
	}
	if !bytes.Equal(restoredDirect, payload) {
		t.Fatalf("direct 8 MiB mismatch: got %d bytes, want %d", len(restoredDirect), len(payload))
	}
	if meta["size"] != float64(len(payload)) {
		t.Fatalf("unexpected metadata: %#v", meta)
	}

	// Verify a client bootstrapped exclusively via a surviving node's /p2p-circuit addr
	// can look up the manifest and recover the full 8 MiB payload over Circuit Relay v2.
	relayedSeed := servers[0].RelayedAddrs()
	if len(relayedSeed) == 0 {
		t.Fatal("surviving seed has no relayed multiaddrs")
	}
	relayedCli := startTestClient(t, relayedSeed, relayNode.ListenAddrs())

	restoredRelayed, _, err := relayedCli.RestoreCheckpoint(ctx, raid.RestoreOptions{
		CheckpointID: manifest.CheckpointID,
		Serializer:   "raw",
	})
	if err != nil {
		t.Fatalf("relayed RestoreCheckpoint 8 MiB: %v", err)
	}
	if !bytes.Equal(restoredRelayed, payload) {
		t.Fatalf("relayed 8 MiB mismatch: got %d bytes, want %d", len(restoredRelayed), len(payload))
	}
}

func TestCorruptShardFailover(t *testing.T) {
	servers := startTestCluster(t, 6, nil)
	byPID := make(map[string]*raid.PeerServer, len(servers))
	for _, s := range servers {
		byPID[s.PeerID().String()] = s
	}

	cli := startTestClient(t, servers[0].ListenAddrs(), nil)
	payload := []byte("corrupt-shard-failover-verification-payload-0123456789")

	ctx := context.Background()
	manifest, err := cli.StoreCheckpoint(ctx, payload, raid.StoreOptions{
		CheckpointID: "chk_corrupt_1",
		K:            4,
		M:            2,
		Serializer:   "raw",
	})
	if err != nil {
		t.Fatalf("StoreCheckpoint: %v", err)
	}

	// Flip bytes on disk for one stored shard.
	targetChk := manifest.Chunks[1]
	holder := byPID[targetChk.PeerID]
	if holder == nil {
		t.Fatalf("holder peer %s not found", targetChk.PeerID)
	}
	chunkPath := filepath.Join(holder.Storage().Dir(), targetChk.ChunkID+".chunk")
	rawChunk, err := os.ReadFile(chunkPath)
	if err != nil {
		t.Fatalf("read shard %s: %v", chunkPath, err)
	}
	rawChunk[0] ^= 0xff
	if err := os.WriteFile(chunkPath, rawChunk, 0o644); err != nil {
		t.Fatalf("corrupt shard %s: %v", chunkPath, err)
	}

	restored, _, err := cli.RestoreCheckpoint(ctx, raid.RestoreOptions{
		CheckpointID: manifest.CheckpointID,
		Serializer:   "raw",
	})
	if err != nil {
		t.Fatalf("RestoreCheckpoint with corrupt shard: %v", err)
	}
	if !bytes.Equal(restored, payload) {
		t.Fatalf("restored payload mismatch: got %q, want %q", restored, payload)
	}
}

func TestAllSerializersOverLiveMesh(t *testing.T) {
	servers := startTestCluster(t, 3, nil)
	cli := startTestClient(t, servers[0].ListenAddrs(), nil)
	ctx := context.Background()

	cases := []struct {
		name    string
		payload []byte
	}{
		{"raw", []byte{0x00, 0x01, 0x02, 0xff, 'r', 'a', 'w'}},
		{"tensor", []byte("float16-activation-tensor-bytes")},
		{"json", []byte(`{"step":42,"tokens":["hi","go"]}`)},
	}

	for _, tc := range cases {
		manifest, err := cli.StoreCheckpoint(ctx, tc.payload, raid.StoreOptions{
			CheckpointID: "chk_ser_" + tc.name,
			K:            2,
			M:            1,
			Serializer:   tc.name,
			Metadata:     map[string]any{"fmt": tc.name},
		})
		if err != nil {
			t.Fatalf("StoreCheckpoint(%s): %v", tc.name, err)
		}
		got, meta, err := cli.RestoreCheckpoint(ctx, raid.RestoreOptions{
			CheckpointID: manifest.CheckpointID,
			Serializer:   tc.name,
		})
		if err != nil {
			t.Fatalf("RestoreCheckpoint(%s): %v", tc.name, err)
		}
		if !bytes.Equal(got, tc.payload) {
			t.Fatalf("%s payload mismatch: got %x, want %x", tc.name, got, tc.payload)
		}
		if meta["fmt"] != tc.name {
			t.Fatalf("%s metadata mismatch: %#v", tc.name, meta)
		}
	}
}

func TestPeerRestartRejoinsFromKnownPeers(t *testing.T) {
	ctx := context.Background()
	timeouts := testTimeouts()

	seed, err := raid.NewPeerServer(raid.PeerServerConfig{
		NodeID:          "seed",
		Role:            p2p.RoleSeed,
		Host:            "127.0.0.1",
		Port:            0,
		StorageDir:      filepath.Join(t.TempDir(), "seed"),
		RefreshInterval: 30 * time.Second,
		Timeouts:        timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer seed: %v", err)
	}
	if err := seed.Start(ctx); err != nil {
		t.Fatalf("start seed: %v", err)
	}
	defer seed.Close()

	peerDir := filepath.Join(t.TempDir(), "peer")
	peer1, err := raid.NewPeerServer(raid.PeerServerConfig{
		NodeID:          "peer-rejoin",
		Role:            p2p.RolePeer,
		Host:            "127.0.0.1",
		Port:            0,
		StorageDir:      peerDir,
		SeedAddrs:       seed.ListenAddrs(),
		RefreshInterval: 30 * time.Second,
		Timeouts:        timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer peer1: %v", err)
	}
	if err := peer1.Start(ctx); err != nil {
		t.Fatalf("start peer1: %v", err)
	}

	origID := peer1.PeerID()
	if err := peer1.Close(); err != nil {
		t.Fatalf("close peer1: %v", err)
	}

	// Verify known_peers.json was written.
	knownPath := filepath.Join(peerDir, "known_peers.json")
	if info, err := os.Stat(knownPath); err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty %s, err=%v", knownPath, err)
	}

	// Restart with same StorageDir and NO explicit SeedAddrs.
	peer2, err := raid.NewPeerServer(raid.PeerServerConfig{
		NodeID:          "peer-rejoin",
		Role:            p2p.RolePeer,
		Host:            "127.0.0.1",
		Port:            0,
		StorageDir:      peerDir,
		SeedAddrs:       nil,
		RefreshInterval: 30 * time.Second,
		Timeouts:        timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer peer2: %v", err)
	}
	if err := peer2.Start(ctx); err != nil {
		t.Fatalf("start peer2: %v", err)
	}
	defer peer2.Close()

	if peer2.PeerID() != origID {
		t.Fatalf("restarted peer ID = %s, want %s", peer2.PeerID(), origID)
	}

	deadline := time.Now().Add(5 * time.Second)
	connected := false
	for time.Now().Before(deadline) {
		for _, pi := range peer2.Node().KnownStoragePeers() {
			if pi.ID == seed.PeerID() {
				connected = true
				break
			}
		}
		if connected {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !connected {
		t.Fatalf("restarted peer did not reconnect to seed %s from known_peers.json", seed.PeerID())
	}
}
