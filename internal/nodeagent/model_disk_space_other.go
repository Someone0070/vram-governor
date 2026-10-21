//go:build !linux && !windows

package nodeagent

import (
	"fmt"
	"os"
)

func modelDiskFree(path string) (int64, error) {
	return 0, fmt.Errorf("model disk space measurement unavailable")
}

func openDiskPartial(path string) (*os.File, error) {
	return nil, fmt.Errorf("safe model copy unsupported on this platform")
}
