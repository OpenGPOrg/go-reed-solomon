//go:build !linux

package p2p

func temporaryIPv6Set() map[[16]byte]struct{} {
	return nil
}
