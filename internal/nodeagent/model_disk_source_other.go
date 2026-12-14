//go:build !linux && !windows

package nodeagent

import (
	"context"
	"fmt"
)

func mountModelSource(ctx context.Context, src ModelSource) (string, error) {
	return "", fmt.Errorf("SMB URL mount unavailable on this platform; configure a local SMB mount path")
}
