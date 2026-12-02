//go:build darwin || linux

package coordinator

import (
	"errors"
	"syscall"
)

func artifactDiskAvailable(path string) (uint64, bool, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if stat.Bsize <= 0 {
		return 0, false, nil
	}
	blocks, blockSize := uint64(stat.Bavail), uint64(stat.Bsize)
	if blocks > ^uint64(0)/blockSize {
		return ^uint64(0), true, nil
	}
	return blocks * blockSize, true, nil
}
