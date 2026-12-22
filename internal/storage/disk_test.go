package storage

import (
	"bytes"
	"slices"
	"testing"
)

func TestDiskStorageLifecycle(t *testing.T) {
	dir := t.TempDir()
	store, err := NewDiskStorage(dir, "node-1")
	if err != nil {
		t.Fatalf("NewDiskStorage: %v", err)
	}

	if exists, size, err := store.HasChunk("missing"); err != nil || exists || size != 0 {
		t.Fatalf("HasChunk(missing) = (%v, %d, %v), want (false, 0, nil)", exists, size, err)
	}
	if data, found, err := store.ReadChunk("missing"); err != nil || found || data != nil {
		t.Fatalf("ReadChunk(missing) = (%v, %v, %v), want (nil, false, nil)", data, found, err)
	}

	payload := []byte("chunk-data-v1")
	written, err := store.WriteChunk("chk_0.a-1", payload)
	if err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	if written != int64(len(payload)) {
		t.Fatalf("written=%d, want %d", written, len(payload))
	}

	exists, size, err := store.HasChunk("chk_0.a-1")
	if err != nil || !exists || size != int64(len(payload)) {
		t.Fatalf("HasChunk = (%v, %d, %v), want (true, %d, nil)", exists, size, err, len(payload))
	}

	got, found, err := store.ReadChunk("chk_0.a-1")
	if err != nil || !found || !bytes.Equal(got, payload) {
		t.Fatalf("ReadChunk = (%q, %v, %v), want (%q, true, nil)", got, found, err, payload)
	}

	// Overwrite atomically.
	payloadV2 := []byte("chunk-data-v2-longer")
	if _, err := store.WriteChunk("chk_0.a-1", payloadV2); err != nil {
		t.Fatalf("WriteChunk overwrite: %v", err)
	}
	got, found, err = store.ReadChunk("chk_0.a-1")
	if err != nil || !found || !bytes.Equal(got, payloadV2) {
		t.Fatalf("ReadChunk overwrite = (%q, %v, %v), want (%q, true, nil)", got, found, err, payloadV2)
	}

	if _, err := store.WriteChunk("chk_1", []byte("second")); err != nil {
		t.Fatalf("WriteChunk second: %v", err)
	}
	ids, err := store.ListChunks()
	if err != nil {
		t.Fatalf("ListChunks: %v", err)
	}
	wantIDs := []string{"chk_0.a-1", "chk_1"}
	if !slices.Equal(ids, wantIDs) {
		t.Fatalf("ListChunks = %v, want %v", ids, wantIDs)
	}

	stats, err := store.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.NodeID != "node-1" || stats.ChunkCount != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	deleted, err := store.DeleteChunk("chk_0.a-1")
	if err != nil || !deleted {
		t.Fatalf("DeleteChunk = (%v, %v), want (true, nil)", deleted, err)
	}
	deleted, err = store.DeleteChunk("chk_0.a-1")
	if err != nil || deleted {
		t.Fatalf("DeleteChunk(again) = (%v, %v), want (false, nil)", deleted, err)
	}
}

func TestDiskStorageRejectsInvalidChunkIDs(t *testing.T) {
	store, err := NewDiskStorage(t.TempDir(), "node-1")
	if err != nil {
		t.Fatalf("NewDiskStorage: %v", err)
	}
	invalid := []string{"", ".", "..", "...", "../escape", "a/b", "a\\b", "bad id", "x\x00y"}
	for _, id := range invalid {
		if _, err := store.WriteChunk(id, []byte("x")); err == nil {
			t.Errorf("WriteChunk(%q): expected error, got nil", id)
		}
		if _, _, err := store.ReadChunk(id); err == nil {
			t.Errorf("ReadChunk(%q): expected error, got nil", id)
		}
		if _, _, err := store.HasChunk(id); err == nil {
			t.Errorf("HasChunk(%q): expected error, got nil", id)
		}
		if _, err := store.DeleteChunk(id); err == nil {
			t.Errorf("DeleteChunk(%q): expected error, got nil", id)
		}
	}
}
