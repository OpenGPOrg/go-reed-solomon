package raid

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/OpenGPOrg/go-reed-solomon/internal/config"
	"github.com/OpenGPOrg/go-reed-solomon/internal/p2p"
)

func TestGroupStoreRestoreWithPeerCrash(t *testing.T) {
	ctx := context.Background()
	timeouts := config.Timeouts{
		Startup:         10 * time.Second,
		Connect:         5 * time.Second,
		DHT:             10 * time.Second,
		StoreChunk:      15 * time.Second,
		StoreCheckpoint: 30 * time.Second,
		GetChunk:        15 * time.Second,
		Restore:         30 * time.Second,
		DeleteChunk:     5 * time.Second,
	}

	const count = 3
	servers := make([]*PeerServer, count)
	var seedAddrs []string
	for i := 0; i < count; i++ {
		role := p2p.RolePeer
		if i == 0 {
			role = p2p.RoleSeed
		}
		nodeID := fmt.Sprintf("grp-node-%d", i)
		srv, err := NewPeerServer(PeerServerConfig{
			NodeID:          nodeID,
			Role:            role,
			Host:            "127.0.0.1",
			Port:            0,
			StorageDir:      filepath.Join(t.TempDir(), nodeID),
			SeedAddrs:       seedAddrs,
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

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if len(servers[0].Node().KnownStoragePeers()) >= count-1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(servers[0].Node().KnownStoragePeers()); got < count-1 {
		t.Fatalf("cluster convergence failed: seed sees %d peers, want %d", got, count-1)
	}

	client, err := NewClient(ctx, ClientConfig{
		ClientID:  "grp-test-client",
		Host:      "127.0.0.1",
		Port:      0,
		SeedAddrs: seedAddrs,
		Timeouts:  timeouts,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	type spec struct {
		id       string
		startPos uint32
		nTokens  uint32
		size     int
		data     []byte
	}
	specs := []spec{
		{id: "cp0", startPos: 0, nTokens: 26, size: 128 * 1024},
		{id: "cp1", startPos: 26, nTokens: 32, size: 160 * 1024},
		{id: "cp2", startPos: 58, nTokens: 32, size: 160 * 1024},
	}

	const groupKey = "sess-test_29"
	for i := range specs {
		specs[i].data = make([]byte, specs[i].size)
		if _, err := rand.Read(specs[i].data); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		gm, err := client.StoreGroupCheckpoint(ctx, specs[i].data, GroupStoreOptions{
			GroupKey:     groupKey,
			CheckpointID: specs[i].id,
			StartPos:     specs[i].startPos,
			NTokens:      specs[i].nTokens,
			K:            2,
			M:            1,
		})
		if err != nil {
			t.Fatalf("StoreGroupCheckpoint(%s): %v", specs[i].id, err)
		}
		if len(gm.Checkpoints) != i+1 {
			t.Fatalf("expected %d checkpoints in group manifest, got %d", i+1, len(gm.Checkpoints))
		}
	}

	// Simulate crashing 1 passive storage peer (RS k=2, m=1 must survive).
	if err := servers[2].Close(); err != nil {
		t.Fatalf("close peer 2: %v", err)
	}

	restored, err := client.RestoreGroup(ctx, groupKey)
	if err != nil {
		t.Fatalf("RestoreGroup: %v", err)
	}
	if len(restored) != len(specs) {
		t.Fatalf("got %d restored checkpoints, want %d", len(restored), len(specs))
	}
	for i, s := range specs {
		if restored[i].CheckpointID != s.id || restored[i].StartPos != s.startPos || restored[i].NTokens != s.nTokens {
			t.Fatalf("mismatch at index %d: got (%s, %d, %d) want (%s, %d, %d)",
				i, restored[i].CheckpointID, restored[i].StartPos, restored[i].NTokens,
				s.id, s.startPos, s.nTokens)
		}
		if !bytes.Equal(restored[i].Payload, s.data) {
			t.Fatalf("payload bytes mismatch for %s", s.id)
		}
	}
}
