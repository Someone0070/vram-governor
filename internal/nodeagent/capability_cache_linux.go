//go:build linux

package nodeagent

import (
	"fmt"
	"golang.org/x/sys/unix"
	"os"
	"unsafe"
)

func capabilityCacheFraction(path string) (float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if st.Size() <= 0 {
		return 0, fmt.Errorf("empty GGUF")
	}
	// Mapping without touching pages observes cache residency without warming the file.
	data, err := unix.Mmap(int(f.Fd()), 0, int(st.Size()), unix.PROT_NONE, unix.MAP_SHARED)
	if err != nil {
		return 0, err
	}
	defer unix.Munmap(data)
	page := int64(os.Getpagesize())
	pages := (st.Size() + page - 1) / page
	vec := make([]byte, int(pages))
	_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&data[0])), uintptr(len(data)), uintptr(unsafe.Pointer(&vec[0])))
	if errno != 0 {
		return 0, errno
	}
	var bytes int64
	for i, v := range vec {
		if v&1 != 0 {
			n := page
			if remaining := st.Size() - int64(i)*page; remaining < n {
				n = remaining
			}
			bytes += n
		}
	}
	return float64(bytes) / float64(st.Size()), nil
}
