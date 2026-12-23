package p2p

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/libp2p/go-libp2p/core/pnet"
)

const pskV1Prefix = "/key/swarm/psk/1.0.0/"

// ParsePSK parses a private-network pre-shared key from:
//   - empty string -> (nil, nil)
//   - a libp2p V1 PSK formatted string starting with "/key/swarm/psk/1.0.0/"
//   - a path to an existing regular file containing a V1 PSK, 64-char hex, or passphrase
//   - a 64-character hex string (32 raw bytes)
//   - any other non-empty passphrase (hashed with SHA-256 to 32 bytes)
func ParsePSK(input string) (pnet.PSK, error) {
	return parsePSK(input, false)
}

func parsePSK(input string, fromFile bool) (pnet.PSK, error) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return nil, nil
	}

	if strings.HasPrefix(trimmed, pskV1Prefix) {
		psk, err := pnet.DecodeV1PSK(strings.NewReader(trimmed))
		if err != nil {
			return nil, fmt.Errorf("decode V1 PSK: %w", err)
		}
		return psk, nil
	}

	if !fromFile {
		if info, err := os.Stat(trimmed); err == nil && info.Mode().IsRegular() {
			raw, err := os.ReadFile(trimmed)
			if err != nil {
				return nil, fmt.Errorf("read PSK file %q: %w", trimmed, err)
			}
			return parsePSK(string(raw), true)
		}
	}

	if len(trimmed) == 64 {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == 32 {
			return pnet.PSK(decoded), nil
		}
	}

	sum := sha256.Sum256([]byte(trimmed))
	return pnet.PSK(sum[:]), nil
}
