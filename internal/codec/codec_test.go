package codec

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestRSCodecRoundTripSizes(t *testing.T) {
	c, err := New(4, 2)
	if err != nil {
		t.Fatalf("New(4, 2) failed: %v", err)
	}
	if c.K() != 4 || c.M() != 2 || c.N() != 6 {
		t.Fatalf("unexpected dimensions: k=%d m=%d n=%d", c.K(), c.M(), c.N())
	}

	sizes := []int{0, 1, 3, 4, 5, 17, 1024, 1 << 20}
	for _, size := range sizes {
		payload := make([]byte, size)
		if size > 0 {
			if _, err := rand.Read(payload); err != nil {
				t.Fatalf("rand.Read(%d): %v", size, err)
			}
		}

		shards, origLen, err := c.Encode(payload)
		if err != nil {
			t.Fatalf("Encode(size=%d) failed: %v", size, err)
		}
		if origLen != size {
			t.Fatalf("origLen=%d, want %d", origLen, size)
		}
		if len(shards) != c.N() {
			t.Fatalf("got %d shards, want %d", len(shards), c.N())
		}

		// Verify all combinations of dropping any 2 shards for (k=4, m=2).
		for dropA := 0; dropA < c.N(); dropA++ {
			for dropB := dropA + 1; dropB < c.N(); dropB++ {
				var avail [][]byte
				var idxs []int
				for i := 0; i < c.N(); i++ {
					if i == dropA || i == dropB {
						continue
					}
					avail = append(avail, shards[i])
					idxs = append(idxs, i)
				}
				got, err := c.Decode(avail, idxs, origLen)
				if err != nil {
					t.Fatalf("Decode(size=%d, drop=%d,%d) failed: %v", size, dropA, dropB, err)
				}
				if !bytes.Equal(got, payload) {
					t.Fatalf("Decode(size=%d, drop=%d,%d) payload mismatch", size, dropA, dropB)
				}
			}
		}
	}
}

func TestRSCodecDecodeMoreThanKShards(t *testing.T) {
	c, err := New(4, 2)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	payload := []byte("hello reed-solomon world with extra shards")
	shards, origLen, err := c.Encode(payload)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	got, err := c.Decode(shards, []int{0, 1, 2, 3, 4, 5}, origLen)
	if err != nil {
		t.Fatalf("Decode with all shards failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}

func TestRSCodecErrors(t *testing.T) {
	badParams := [][2]int{{0, 2}, {-1, 2}, {4, 0}, {4, -1}, {200, 57}}
	for _, p := range badParams {
		if _, err := New(p[0], p[1]); err == nil {
			t.Errorf("New(%d, %d) expected error, got nil", p[0], p[1])
		}
	}

	c, err := New(4, 2)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	shards, origLen, err := c.Encode([]byte("0123456789"))
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	cases := []struct {
		name    string
		avail   [][]byte
		idxs    []int
		origLen int
	}{
		{"negative originalLen", shards[:4], []int{0, 1, 2, 3}, -1},
		{"length mismatch", shards[:4], []int{0, 1, 2}, origLen},
		{"insufficient shards", shards[:3], []int{0, 1, 2}, origLen},
		{"index out of range low", shards[:4], []int{-1, 1, 2, 3}, origLen},
		{"index out of range high", shards[:4], []int{0, 1, 2, 6}, origLen},
		{"duplicate index", shards[:4], []int{0, 1, 1, 3}, origLen},
		{"empty shard", [][]byte{shards[0], {}, shards[2], shards[3]}, []int{0, 1, 2, 3}, origLen},
		{"mismatched shard size", [][]byte{shards[0], shards[1][:1], shards[2], shards[3]}, []int{0, 1, 2, 3}, origLen},
		{"originalLen exceeds capacity", shards[:4], []int{0, 1, 2, 3}, len(shards[0])*4 + 1},
	}

	for _, tc := range cases {
		if _, err := c.Decode(tc.avail, tc.idxs, tc.origLen); err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}
}

func TestRSCodecEncodeFileDecodeFilesRoundTrip(t *testing.T) {
	c, err := New(2, 1)
	if err != nil {
		t.Fatalf("New(2, 1) failed: %v", err)
	}
	dir := t.TempDir()

	// Test empty, tiny odd, and multi-stripe (> DefaultStripeBytes) sizes.
	sizes := []int{0, 1, 17, DefaultStripeBytes*2 + 12345}
	for _, size := range sizes {
		payload := make([]byte, size)
		if size > 0 {
			if _, err := rand.Read(payload); err != nil {
				t.Fatalf("rand.Read(%d): %v", size, err)
			}
		}

		srcPath := filepath.Join(dir, "src.bin")
		if err := os.WriteFile(srcPath, payload, 0o600); err != nil {
			t.Fatalf("write src: %v", err)
		}

		dstPaths := []string{
			filepath.Join(dir, "s0.chunk"),
			filepath.Join(dir, "s1.chunk"),
			filepath.Join(dir, "s2.chunk"),
		}
		origLen, shardSize, sums, err := c.EncodeFile(srcPath, dstPaths)
		if err != nil {
			t.Fatalf("EncodeFile(size=%d): %v", size, err)
		}
		if origLen != int64(size) {
			t.Fatalf("origLen=%d want %d", origLen, size)
		}
		if len(sums) != 3 || shardSize <= 0 {
			t.Fatalf("unexpected shardSize=%d len(sums)=%d", shardSize, len(sums))
		}

		// Verify all drop-1 combinations produce exact original bytes.
		for drop := 0; drop < 3; drop++ {
			var paths []string
			var idxs []int
			for i := 0; i < 3; i++ {
				if i == drop {
					continue
				}
				paths = append(paths, dstPaths[i])
				idxs = append(idxs, i)
			}
			outPath := filepath.Join(dir, "out.bin")
			if err := c.DecodeFiles(paths, idxs, origLen, outPath); err != nil {
				t.Fatalf("DecodeFiles(size=%d, drop=%d): %v", size, drop, err)
			}
			got, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatalf("read out: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("DecodeFiles(size=%d, drop=%d) payload mismatch", size, drop)
			}
		}
	}
}
