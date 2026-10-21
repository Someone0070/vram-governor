//go:build linux

package nodeagent

import (
	"fmt"
	"golang.org/x/sys/unix"
	"os"
)

func modelDiskFree(path string) (int64, error) {
	var s unix.Statfs_t
	if e := unix.Statfs(path, &s); e != nil {
		return 0, e
	}
	return int64(s.Bavail) * s.Bsize, nil
}

func openDiskPartial(path string) (*os.File, error) {
	fd, e := unix.Open(path, unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if e != nil {
		return nil, e
	}
	var st unix.Stat_t
	if e = unix.Fstat(fd, &st); e != nil || st.Nlink != 1 || st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("partial file is not a private regular file")
	}
	return os.NewFile(uintptr(fd), path), nil
}
