//go:build unix

package storage

import "syscall"

func freeBytes(dir string) uint64 {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		return 0
	}
	if stat.Bsize <= 0 {
		return 0
	}
	return stat.Bavail * uint64(stat.Bsize)
}
