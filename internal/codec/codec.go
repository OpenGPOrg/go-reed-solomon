// Package codec provides Reed-Solomon (k, m) erasure coding backed by klauspost/reedsolomon.
package codec

import (
	"fmt"

	"github.com/klauspost/reedsolomon"
)

// RSCodec wraps a Reed-Solomon encoder/decoder configured with k data shards and m parity shards.
type RSCodec struct {
	k   int
	m   int
	n   int
	enc reedsolomon.Encoder
}

// New constructs an RSCodec for k data shards and m parity shards.
// Both k and m must be >= 1 and k + m must be <= 256 (GF(2^8)).
func New(k, m int) (*RSCodec, error) {
	if k < 1 {
		return nil, fmt.Errorf("k (data shards) must be >= 1, got %d", k)
	}
	if m < 1 {
		return nil, fmt.Errorf("m (parity shards) must be >= 1, got %d", m)
	}
	if k+m > 256 {
		return nil, fmt.Errorf("total shards (k + m) must be <= 256 in GF(2^8), got %d", k+m)
	}
	enc, err := reedsolomon.New(k, m)
	if err != nil {
		return nil, fmt.Errorf("create reed-solomon encoder: %w", err)
	}
	return &RSCodec{
		k:   k,
		m:   m,
		n:   k + m,
		enc: enc,
	}, nil
}

// K returns the number of data shards required to reconstruct the payload.
func (c *RSCodec) K() int { return c.k }

// M returns the number of parity shards.
func (c *RSCodec) M() int { return c.m }

// N returns the total number of shards (k + m).
func (c *RSCodec) N() int { return c.n }

// Encode splits data into k equal zero-padded data shards and generates m parity shards.
// It returns all k + m shards and the original unpadded byte length.
func (c *RSCodec) Encode(data []byte) ([][]byte, int, error) {
	originalLen := len(data)
	shardSize := 1
	if originalLen > 0 {
		shardSize = (originalLen + c.k - 1) / c.k
	}

	shards := make([][]byte, c.n)
	for i := 0; i < c.n; i++ {
		shards[i] = make([]byte, shardSize)
	}

	for i := 0; i < c.k; i++ {
		start := i * shardSize
		if start >= originalLen {
			break
		}
		end := start + shardSize
		if end > originalLen {
			end = originalLen
		}
		copy(shards[i], data[start:end])
	}

	if err := c.enc.Encode(shards); err != nil {
		return nil, 0, fmt.Errorf("encode shards: %w", err)
	}
	return shards, originalLen, nil
}

// Decode reconstructs the original data from at least k surviving shards and their 0-based indices.
// Caller-provided shard slices are never mutated.
func (c *RSCodec) Decode(available [][]byte, indices []int, originalLen int) ([]byte, error) {
	if originalLen < 0 {
		return nil, fmt.Errorf("originalLen must be >= 0, got %d", originalLen)
	}
	if len(available) != len(indices) {
		return nil, fmt.Errorf("available (%d) and indices (%d) lengths must match", len(available), len(indices))
	}
	if len(available) < c.k {
		return nil, fmt.Errorf("insufficient shards for reconstruction: got %d, need at least %d (k=%d, m=%d)", len(available), c.k, c.k, c.m)
	}

	shardSize := -1
	seen := make(map[int]struct{}, len(indices))
	shards := make([][]byte, c.n)
	placed := 0

	for i, idx := range indices {
		if idx < 0 || idx >= c.n {
			return nil, fmt.Errorf("shard index %d out of range [0, %d)", idx, c.n)
		}
		if _, dup := seen[idx]; dup {
			return nil, fmt.Errorf("duplicate shard index %d", idx)
		}
		seen[idx] = struct{}{}

		blk := available[i]
		if len(blk) == 0 {
			return nil, fmt.Errorf("shard at index %d is empty", idx)
		}
		if shardSize == -1 {
			shardSize = len(blk)
		} else if len(blk) != shardSize {
			return nil, fmt.Errorf("mismatched shard size at index %d: got %d, want %d", idx, len(blk), shardSize)
		}

		// Use the first k unique shards for deterministic reconstruction semantics.
		if placed < c.k {
			cp := make([]byte, shardSize)
			copy(cp, blk)
			shards[idx] = cp
			placed++
		}
	}

	if originalLen > shardSize*c.k {
		return nil, fmt.Errorf("originalLen %d exceeds reconstructed capacity %d (k=%d, shardSize=%d)", originalLen, shardSize*c.k, c.k, shardSize)
	}

	if err := c.enc.ReconstructData(shards); err != nil {
		return nil, fmt.Errorf("reconstruct data shards: %w", err)
	}

	out := make([]byte, 0, shardSize*c.k)
	for i := 0; i < c.k; i++ {
		out = append(out, shards[i]...)
	}
	return out[:originalLen], nil
}
