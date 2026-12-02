//go:build !darwin && !linux

package coordinator

func artifactDiskAvailable(string) (uint64, bool, error) {
	return 0, false, nil
}
