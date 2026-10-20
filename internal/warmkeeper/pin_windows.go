//go:build windows

package warmkeeper

import (
	"errors"
	"golang.org/x/sys/windows"
	"os"
	"path/filepath"
)

var errUnsupported = errors.New("warm keeper requires Linux")

func PinFile(string, func() bool) (Pin, error) { return nil, errUnsupported }
func MemAvailable() (int64, error)             { return 0, errUnsupported }
func MemTotal() (int64, error)                 { return 0, errUnsupported }

func statFile(path string) (FileID, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return FileID{}, err
	}
	f, err := os.Open(resolved)
	if err != nil {
		return FileID{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return FileID{}, err
	}
	if !fi.Mode().IsRegular() {
		return FileID{}, errors.New("not a regular file")
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return FileID{}, err
	}
	return FileID{Path: resolved, Device: uint64(info.VolumeSerialNumber), Inode: uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow), Size: fi.Size(), Mtime: fi.ModTime().UnixNano()}, nil
}
