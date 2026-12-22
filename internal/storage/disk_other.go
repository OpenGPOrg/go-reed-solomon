//go:build !unix

package storage

func freeBytes(_ string) uint64 {
	return 0
}
