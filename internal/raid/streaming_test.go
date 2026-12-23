package raid

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
)

func TestStreamingCheckpointFileRoundTripAndDropout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := t.TempDir()
	timeouts := config.DefaultTimeouts()
	timeouts.Startup = 15 * time.Second
	timeouts.DHT = 15 * time.Second
	timeouts.StoreChunk = 20 * time.Second
	timeouts.StoreCheckpoint = 30 * time.Second
	timeouts.Restore = 30 * time.Second

	seed, err := NewPeerServer(PeerServerConfig{
		NodeID:     "seed",
		Role:       p2p.RoleSeed,
		Host:       "127.0.0.1",
		Port:       0,
		StorageDir: filepath.Join(dir, "seed"),
		NoRelay:    true,
		Timeouts:   timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer seed: %v", err)
	}
	if err := seed.Start(ctx); err != nil {
		t.Fatalf("seed.Start: %v", err)
	}
	defer seed.Close()

	seedAddr := seed.PrimaryAddr()
	p1, err := NewPeerServer(PeerServerConfig{
		NodeID:     "p1",
		Role:       p2p.RolePeer,
		Host:       "127.0.0.1",
		Port:       0,
		StorageDir: filepath.Join(dir, "p1"),
		SeedAddrs:  []string{seedAddr},
		NoRelay:    true,
		Timeouts:   timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer p1: %v", err)
	}
	if err := p1.Start(ctx); err != nil {
		t.Fatalf("p1.Start: %v", err)
	}
	defer p1.Close()

	p2, err := NewPeerServer(PeerServerConfig{
		NodeID:     "p2",
		Role:       p2p.RolePeer,
		Host:       "127.0.0.1",
		Port:       0,
		StorageDir: filepath.Join(dir, "p2"),
		SeedAddrs:  []string{seedAddr},
		NoRelay:    true,
		Timeouts:   timeouts,
	})
	if err != nil {
		t.Fatalf("NewPeerServer p2: %v", err)
	}
	if err := p2.Start(ctx); err != nil {
		t.Fatalf("p2.Start: %v", err)
	}

	// Wait briefly for DHT routing tables to populate.
	time.Sleep(500 * time.Millisecond)

	// Create 12 MiB random file (> 2x StreamFrameBytes) to verify multi-frame streaming.
	srcData := make([]byte, 12*1024*1024+777)
	if _, err := rand.Read(srcData); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	srcPath := filepath.Join(dir, "input_12m.bin")
	if err := os.WriteFile(srcPath, srcData, 0o600); err != nil {
		t.Fatalf("write input: %v", err)
	}

	client, err := NewClient(ctx, ClientConfig{
		ClientID:  "cli",
		Host:      "127.0.0.1",
		Port:      0,
		SeedAddrs: []string{seedAddr},
		NoRelay:   true,
		Timeouts:  timeouts,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	manifest, err := client.StoreCheckpointFile(ctx, srcPath, StoreOptions{
		CheckpointID: "stream_12m",
		K:            2,
		M:            1,
		Serializer:   "raw",
		Metadata:     map[string]any{"size": len(srcData)},
	})
	if err != nil {
		t.Fatalf("StoreCheckpointFile: %v", err)
	}
	if len(manifest.Chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(manifest.Chunks))
	}

	// Normal restore (3/3 online).
	out1 := filepath.Join(dir, "restored1.bin")
	n1, _, err := client.RestoreCheckpointFile(ctx, out1, RestoreOptions{
		CheckpointID: "stream_12m",
		Serializer:   "raw",
	})
	if err != nil {
		t.Fatalf("RestoreCheckpointFile (all online): %v", err)
	}
	if n1 != int64(len(srcData)) {
		t.Fatalf("restored length %d != %d", n1, len(srcData))
	}
	got1, err := os.ReadFile(out1)
	if err != nil || !bytes.Equal(got1, srcData) {
		t.Fatalf("restored1 bytes mismatch (err=%v)", err)
	}

	// Kill p2 and verify 2+1 parity recovery.
	_ = p2.Close()
	out2 := filepath.Join(dir, "restored2.bin")
	if _, _, err := client.RestoreCheckpointFile(ctx, out2, RestoreOptions{
		CheckpointID: "stream_12m",
		Serializer:   "raw",
	}); err != nil {
		t.Fatalf("RestoreCheckpointFile (p2 offline): %v", err)
	}
	got2, err := os.ReadFile(out2)
	if err != nil || !bytes.Equal(got2, srcData) {
		t.Fatalf("restored2 bytes mismatch (err=%v)", err)
	}
}

func TestNoRelayMediaRejectsRelayedStorageStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()

	// Start a relay node on loopback.
	relayCfg := p2p.DefaultNodeConfig(p2p.RoleRelay)
	relayCfg.ListenHost = "127.0.0.1"
	relayCfg.ListenPort = 0
	relayCfg.KeyPath = filepath.Join(dir, "relay.key")
	relayNode, err := p2p.NewNode(ctx, relayCfg)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relayNode.Close()

	// Target peer reserves on relay with --no-relay-media enabled.
	targetCfg := p2p.DefaultNodeConfig(p2p.RolePeer)
	targetCfg.NodeID = "target"
	targetCfg.ListenHost = "127.0.0.1"
	targetCfg.ListenPort = 0
	targetCfg.KeyPath = filepath.Join(dir, "target.key")
	targetCfg.RelayAddrs = relayNode.ListenAddrs()
	targetCfg.NoRelayMedia = true
	targetNode, err := p2p.NewNode(ctx, targetCfg)
	if err != nil {
		t.Fatalf("start target: %v", err)
	}
	defer targetNode.Close()

	targetNode.RegisterRPCHandler("GetChunk", func(_ context.Context, _ []byte) ([]byte, error) {
		return []byte("ok"), nil
	})

	// Wait for relay reservation.
	deadline := time.Now().Add(5 * time.Second)
	for len(targetNode.RelayedAddrs()) == 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	relayed := targetNode.RelayedAddrs()
	if len(relayed) == 0 {
		t.Fatalf("target did not obtain a relay reservation")
	}

	// Client with --no-relay-media dials ONLY the relayed circuit address (no direct addrs).
	clientCfg := p2p.DefaultNodeConfig(p2p.RoleClient)
	clientCfg.NodeID = "client"
	clientCfg.ListenHost = "127.0.0.1"
	clientCfg.ListenPort = 0
	clientCfg.KeyPath = filepath.Join(dir, "client.key")
	clientCfg.RelayAddrs = relayNode.ListenAddrs()
	clientCfg.NoRelayMedia = true
	clientNode, err := p2p.NewNode(ctx, clientCfg)
	if err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer clientNode.Close()

	infos, err := p2p.ParseAddrInfos(relayed)
	if err != nil || len(infos) == 0 {
		t.Fatalf("parse relayed addr: %v", err)
	}

	callCtx, callCancel := context.WithTimeout(ctx, 2*time.Second)
	defer callCancel()
	_, err = clientNode.OpenStorageStream(callCtx, infos[0].ID, infos[0].Addrs)
	if !errors.Is(err, p2p.ErrRelayMediaForbidden) {
		t.Fatalf("expected ErrRelayMediaForbidden, got: %v", err)
	}
}

func TestNoRelayMediaSynthesizesCircuitForSignaling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()

	relayCfg := p2p.DefaultNodeConfig(p2p.RoleRelay)
	relayCfg.ListenHost = "127.0.0.1"
	relayCfg.ListenPort = 0
	relayCfg.KeyPath = filepath.Join(dir, "relay.key")
	relayNode, err := p2p.NewNode(ctx, relayCfg)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relayNode.Close()

	targetCfg := p2p.DefaultNodeConfig(p2p.RolePeer)
	targetCfg.NodeID = "target"
	targetCfg.ListenHost = "127.0.0.1"
	targetCfg.ListenPort = 0
	targetCfg.KeyPath = filepath.Join(dir, "target.key")
	targetCfg.RelayAddrs = relayNode.ListenAddrs()
	targetCfg.NoRelayMedia = true
	targetNode, err := p2p.NewNode(ctx, targetCfg)
	if err != nil {
		t.Fatalf("start target: %v", err)
	}
	defer targetNode.Close()

	deadline := time.Now().Add(5 * time.Second)
	for len(targetNode.RelayedAddrs()) == 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if len(targetNode.RelayedAddrs()) == 0 {
		t.Fatalf("target did not obtain a relay reservation")
	}

	clientCfg := p2p.DefaultNodeConfig(p2p.RoleClient)
	clientCfg.NodeID = "client"
	clientCfg.ListenHost = "127.0.0.1"
	clientCfg.ListenPort = 0
	clientCfg.KeyPath = filepath.Join(dir, "client.key")
	clientCfg.RelayAddrs = relayNode.ListenAddrs()
	clientCfg.NoRelayMedia = true
	clientNode, err := p2p.NewNode(ctx, clientCfg)
	if err != nil {
		t.Fatalf("start client: %v", err)
	}
	defer clientNode.Close()

	// Pass NO targetAddrs (simulating a manifest missing /p2p-circuit).
	// OpenStorageStream should synthesize <relay>/p2p-circuit/p2p/<targetID> to signal via relay.
	callCtx, callCancel := context.WithTimeout(ctx, 2*time.Second)
	defer callCancel()
	_, err = clientNode.OpenStorageStream(callCtx, targetNode.PeerID(), nil)
	if !errors.Is(err, p2p.ErrRelayMediaForbidden) {
		t.Fatalf("expected ErrRelayMediaForbidden, got: %v", err)
	}

	conns := clientNode.Host().Network().ConnsToPeer(targetNode.PeerID())
	if len(conns) == 0 {
		t.Fatalf("expected client to establish a signaling connection to target via synthesized circuit addr")
	}
}
