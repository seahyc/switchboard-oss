//go:build unix

package media

import "syscall"

// realStatfs uses Bavail (blocks available to unprivileged users), not Bfree.
func realStatfs(path string) (total, avail uint64, err error) {
	var s syscall.Statfs_t
	if err := syscall.Statfs(path, &s); err != nil {
		return 0, 0, err
	}
	bs := uint64(s.Bsize)
	return uint64(s.Blocks) * bs, uint64(s.Bavail) * bs, nil
}
