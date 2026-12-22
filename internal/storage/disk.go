// Package storage implements atomic local-disk chunk storage for passive volunteer nodes.
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Stats reports basic storage usage metrics for a node.
type Stats struct {
	NodeID     string `json:"node_id"`
	ChunkCount int    `json:"chunk_count"`
	FreeBytes  uint64 `json:"free_bytes"`
}

// DiskStorage persists Reed-Solomon shards as *.chunk files in a directory.
type DiskStorage struct {
	dir    string
	nodeID string
}

// NewDiskStorage creates a DiskStorage rooted at dir, creating the directory if needed.
func NewDiskStorage(dir, nodeID string) (*DiskStorage, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("storage directory must not be empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create storage directory %q: %w", dir, err)
	}
	return &DiskStorage{
		dir:    dir,
		nodeID: nodeID,
	}, nil
}

// Dir returns the storage root directory path.
func (s *DiskStorage) Dir() string { return s.dir }

// NodeID returns the node identifier associated with this store.
func (s *DiskStorage) NodeID() string { return s.nodeID }

func validateChunkID(chunkID string) error {
	if chunkID == "" {
		return errors.New("invalid chunk_id: empty")
	}
	allDots := true
	for i := 0; i < len(chunkID); i++ {
		c := chunkID[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		isAllowedPunct := c == '-' || c == '_' || c == '.'
		if !isAlphaNum && !isAllowedPunct {
			return fmt.Errorf("invalid chunk_id %q: disallowed character %q", chunkID, c)
		}
		if c != '.' {
			allDots = false
		}
	}
	if allDots {
		return fmt.Errorf("invalid chunk_id %q: must not consist solely of dots", chunkID)
	}
	return nil
}

func (s *DiskStorage) chunkPath(chunkID string) (string, error) {
	if err := validateChunkID(chunkID); err != nil {
		return "", err
	}
	return filepath.Join(s.dir, chunkID+".chunk"), nil
}

// WriteChunk writes data atomically to disk via temp file + fsync + rename.
func (s *DiskStorage) WriteChunk(chunkID string, data []byte) (int64, error) {
	target, err := s.chunkPath(chunkID)
	if err != nil {
		return 0, err
	}

	tmp, err := os.CreateTemp(s.dir, "."+chunkID+".*.tmp")
	if err != nil {
		return 0, fmt.Errorf("create temp chunk file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	n, err := tmp.Write(data)
	if err != nil {
		_ = tmp.Close()
		return 0, fmt.Errorf("write temp chunk file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return 0, fmt.Errorf("sync temp chunk file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return 0, fmt.Errorf("close temp chunk file: %w", err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return 0, fmt.Errorf("rename temp chunk file: %w", err)
	}
	cleanup = false
	return int64(n), nil
}

// ReadChunk reads chunk bytes from disk. It returns (nil, false, nil) if absent.
func (s *DiskStorage) ReadChunk(chunkID string) ([]byte, bool, error) {
	target, err := s.chunkPath(chunkID)
	if err != nil {
		return nil, false, err
	}
	data, err := os.ReadFile(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read chunk %q: %w", chunkID, err)
	}
	return data, true, nil
}

// HasChunk reports whether chunkID exists on disk along with its byte size.
func (s *DiskStorage) HasChunk(chunkID string) (bool, int64, error) {
	target, err := s.chunkPath(chunkID)
	if err != nil {
		return false, 0, err
	}
	info, err := os.Stat(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, 0, nil
		}
		return false, 0, fmt.Errorf("stat chunk %q: %w", chunkID, err)
	}
	if info.IsDir() {
		return false, 0, nil
	}
	return true, info.Size(), nil
}

// DeleteChunk removes chunkID from disk. It returns (false, nil) if the chunk did not exist.
func (s *DiskStorage) DeleteChunk(chunkID string) (bool, error) {
	target, err := s.chunkPath(chunkID)
	if err != nil {
		return false, err
	}
	err = os.Remove(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("delete chunk %q: %w", chunkID, err)
	}
	return true, nil
}

// ListChunks returns the sorted list of chunk IDs present in storage.
func (s *DiskStorage) ListChunks() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("list storage dir: %w", err)
	}
	var ids []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".chunk") {
			ids = append(ids, strings.TrimSuffix(name, ".chunk"))
		}
	}
	sort.Strings(ids)
	return ids, nil
}

// Stats returns the node ID, stored chunk count, and available disk space.
func (s *DiskStorage) Stats() (Stats, error) {
	ids, err := s.ListChunks()
	if err != nil {
		return Stats{}, err
	}
	return Stats{
		NodeID:     s.nodeID,
		ChunkCount: len(ids),
		FreeBytes:  freeBytes(s.dir),
	}, nil
}
