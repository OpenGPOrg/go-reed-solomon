//go:build linux

package p2p

import (
	"bufio"
	"encoding/hex"
	"os"
	"strconv"
	"strings"
)

const (
	ifaFTemporary  uint64 = 0x01
	ifaFDeprecated uint64 = 0x20
)

// temporaryIPv6Set parses /proc/net/if_inet6 and returns IPv6 addresses marked
// temporary or deprecated so AddrsFactory can avoid advertising ephemeral SLAAC IPs.
func temporaryIPv6Set() map[[16]byte]struct{} {
	f, err := os.Open("/proc/net/if_inet6")
	if err != nil {
		return nil
	}
	defer f.Close()

	out := make(map[[16]byte]struct{})
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			continue
		}
		flags, err := strconv.ParseUint(fields[4], 16, 32)
		if err != nil || (flags&(ifaFTemporary|ifaFDeprecated)) == 0 {
			continue
		}
		raw, err := hex.DecodeString(fields[0])
		if err != nil || len(raw) != 16 {
			continue
		}
		var key [16]byte
		copy(key[:], raw)
		out[key] = struct{}{}
	}
	return out
}
