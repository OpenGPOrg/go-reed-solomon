// Package codec provides Reed-Solomon (k, m) erasure coding backed by klauspost/reedsolomon.
package codec

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"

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

// DefaultStripeBytes is the per-shard stripe buffer size used by EncodeFile and DecodeFiles.
const DefaultStripeBytes = 4 * 1024 * 1024

// EncodeFile encodes srcPath in constant RAM (~(k+m)*DefaultStripeBytes) into k+m shard files
// at dstPaths (byte-for-byte compatible with Encode). It returns the original file length,
// per-shard size, and lowercase hex SHA-256 checksum for each shard.
func (c *RSCodec) EncodeFile(srcPath string, dstPaths []string) (int64, int64, []string, error) {
	if len(dstPaths) != c.n {
		return 0, 0, nil, fmt.Errorf("dstPaths length (%d) must equal k+m (%d)", len(dstPaths), c.n)
	}

	src, err := os.Open(srcPath)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("open source file %q: %w", srcPath, err)
	}
	defer src.Close()

	info, err := src.Stat()
	if err != nil {
		return 0, 0, nil, fmt.Errorf("stat source file %q: %w", srcPath, err)
	}
	origLen := info.Size()
	var shardSize int64 = 1
	if origLen > 0 {
		shardSize = (origLen + int64(c.k) - 1) / int64(c.k)
	}

	dstFiles := make([]*os.File, c.n)
	hashers := make([]hash.Hash, c.n)
	for i := 0; i < c.n; i++ {
		f, err := os.OpenFile(dstPaths[i], os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = dstFiles[j].Close()
			}
			return 0, 0, nil, fmt.Errorf("create shard file %q: %w", dstPaths[i], err)
		}
		dstFiles[i] = f
		hashers[i] = sha256.New()
	}
	closeAll := func() {
		for _, f := range dstFiles {
			if f != nil {
				_ = f.Close()
			}
		}
	}

	stripe := int64(DefaultStripeBytes)
	if shardSize < stripe {
		stripe = shardSize
	}
	shards := make([][]byte, c.n)
	for i := 0; i < c.n; i++ {
		shards[i] = make([]byte, stripe)
	}

	for offset := int64(0); offset < shardSize; offset += stripe {
		cur := stripe
		if offset+cur > shardSize {
			cur = shardSize - offset
		}
		curShards := make([][]byte, c.n)
		for i := 0; i < c.n; i++ {
			curShards[i] = shards[i][:cur]
			if i >= c.k {
				continue
			}
			clear(curShards[i])
			srcStart := int64(i)*shardSize + offset
			if srcStart >= origLen {
				continue
			}
			want := cur
			if srcStart+want > origLen {
				want = origLen - srcStart
			}
			if _, err := src.ReadAt(curShards[i][:want], srcStart); err != nil && err != io.EOF {
				closeAll()
				return 0, 0, nil, fmt.Errorf("read source file at %d: %w", srcStart, err)
			}
		}

		if err := c.enc.Encode(curShards); err != nil {
			closeAll()
			return 0, 0, nil, fmt.Errorf("encode stripe at %d: %w", offset, err)
		}

		for i := 0; i < c.n; i++ {
			if _, err := dstFiles[i].Write(curShards[i]); err != nil {
				closeAll()
				return 0, 0, nil, fmt.Errorf("write shard %d at %d: %w", i, offset, err)
			}
			_, _ = hashers[i].Write(curShards[i])
		}
	}

	checksums := make([]string, c.n)
	for i := 0; i < c.n; i++ {
		if err := dstFiles[i].Sync(); err != nil {
			closeAll()
			return 0, 0, nil, fmt.Errorf("sync shard %d: %w", i, err)
		}
		if err := dstFiles[i].Close(); err != nil {
			closeAll()
			return 0, 0, nil, fmt.Errorf("close shard %d: %w", i, err)
		}
		dstFiles[i] = nil
		checksums[i] = hex.EncodeToString(hashers[i].Sum(nil))
	}
	return origLen, shardSize, checksums, nil
}

// DecodeFiles reconstructs origLen bytes directly to outPath in constant RAM from at least k
// surviving shard files and their 0-based indices.
func (c *RSCodec) DecodeFiles(shardPaths []string, indices []int, origLen int64, outPath string) error {
	if origLen < 0 {
		return fmt.Errorf("originalLen must be >= 0, got %d", origLen)
	}
	if len(shardPaths) != len(indices) {
		return fmt.Errorf("shardPaths (%d) and indices (%d) lengths must match", len(shardPaths), len(indices))
	}
	if len(shardPaths) < c.k {
		return fmt.Errorf("insufficient shards for reconstruction: got %d, need at least %d (k=%d, m=%d)", len(shardPaths), c.k, c.k, c.m)
	}

	files := make([]*os.File, c.n)
	defer func() {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}()

	var shardSize int64 = -1
	seen := make(map[int]struct{}, len(indices))
	placed := 0

	for i, idx := range indices {
		if idx < 0 || idx >= c.n {
			return fmt.Errorf("shard index %d out of range [0, %d)", idx, c.n)
		}
		if _, dup := seen[idx]; dup {
			return fmt.Errorf("duplicate shard index %d", idx)
		}
		seen[idx] = struct{}{}

		f, err := os.Open(shardPaths[i])
		if err != nil {
			return fmt.Errorf("open shard %d (%q): %w", idx, shardPaths[i], err)
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("stat shard %d: %w", idx, err)
		}
		if st.Size() == 0 {
			_ = f.Close()
			return fmt.Errorf("shard at index %d is empty", idx)
		}
		if shardSize == -1 {
			shardSize = st.Size()
		} else if st.Size() != shardSize {
			_ = f.Close()
			return fmt.Errorf("mismatched shard size at index %d: got %d, want %d", idx, st.Size(), shardSize)
		}

		if placed < c.k {
			files[idx] = f
			placed++
		} else {
			_ = f.Close()
		}
	}

	if origLen > shardSize*int64(c.k) {
		return fmt.Errorf("originalLen %d exceeds reconstructed capacity %d (k=%d, shardSize=%d)", origLen, shardSize*int64(c.k), c.k, shardSize)
	}

	out, err := os.OpenFile(outPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create output file %q: %w", outPath, err)
	}
	cleanupOut := true
	defer func() {
		if cleanupOut {
			_ = out.Close()
			_ = os.Remove(outPath)
		}
	}()

	stripe := int64(DefaultStripeBytes)
	if shardSize < stripe {
		stripe = shardSize
	}
	bufs := make([][]byte, c.n)
	for i := 0; i < c.n; i++ {
		bufs[i] = make([]byte, stripe)
	}

	for offset := int64(0); offset < shardSize; offset += stripe {
		cur := stripe
		if offset+cur > shardSize {
			cur = shardSize - offset
		}
		curShards := make([][]byte, c.n)
		for i := 0; i < c.n; i++ {
			if files[i] == nil {
				curShards[i] = nil
				continue
			}
			slice := bufs[i][:cur]
			if _, err := io.ReadFull(files[i], slice); err != nil {
				return fmt.Errorf("read shard %d at %d: %w", i, offset, err)
			}
			curShards[i] = slice
		}

		if err := c.enc.ReconstructData(curShards); err != nil {
			return fmt.Errorf("reconstruct stripe at %d: %w", offset, err)
		}

		for i := 0; i < c.k; i++ {
			dstStart := int64(i)*shardSize + offset
			if dstStart >= origLen {
				continue
			}
			want := cur
			if dstStart+want > origLen {
				want = origLen - dstStart
			}
			if _, err := out.WriteAt(curShards[i][:want], dstStart); err != nil {
				return fmt.Errorf("write output at %d: %w", dstStart, err)
			}
		}
	}

	if err := out.Truncate(origLen); err != nil {
		return fmt.Errorf("truncate output: %w", err)
	}
	if err := out.Sync(); err != nil {
		return fmt.Errorf("sync output: %w", err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("close output: %w", err)
	}
	cleanupOut = false
	return nil
}
