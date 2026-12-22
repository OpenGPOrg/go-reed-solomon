package codec

import (
	"bytes"
	"crypto/rand"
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
