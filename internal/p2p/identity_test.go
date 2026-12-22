package p2p

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
)

func TestLoadOrGenerateKeyEphemeral(t *testing.T) {
	k1, err := LoadOrGenerateKey("")
	if err != nil {
		t.Fatalf("LoadOrGenerateKey empty 1: %v", err)
	}
	k2, err := LoadOrGenerateKey("")
	if err != nil {
		t.Fatalf("LoadOrGenerateKey empty 2: %v", err)
	}
	id1, err := peer.IDFromPrivateKey(k1)
	if err != nil {
		t.Fatalf("IDFromPrivateKey 1: %v", err)
	}
	id2, err := peer.IDFromPrivateKey(k2)
	if err != nil {
		t.Fatalf("IDFromPrivateKey 2: %v", err)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct ephemeral peer IDs, both were %s", id1)
	}
}

func TestLoadOrGenerateKeyPersistAndReload(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "nested", "peer.key")

	k1, err := LoadOrGenerateKey(keyPath)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}
	id1, err := peer.IDFromPrivateKey(k1)
	if err != nil {
		t.Fatalf("IDFromPrivateKey 1: %v", err)
	}

	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat key: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("key permissions = %o, want 0600", perm)
	}

	k2, err := LoadOrGenerateKey(keyPath)
	if err != nil {
		t.Fatalf("reload key: %v", err)
	}
	id2, err := peer.IDFromPrivateKey(k2)
	if err != nil {
		t.Fatalf("IDFromPrivateKey 2: %v", err)
	}
	if id1 != id2 {
		t.Fatalf("reloaded peer ID %s != created peer ID %s", id2, id1)
	}
}
