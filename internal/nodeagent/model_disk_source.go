package nodeagent

import (
	"context"
	"fmt"
	"strings"
)

func (d *modelDisk) sourceRoot(ctx context.Context, id string, src ModelSource) (string, error) {
	if !strings.HasPrefix(src.Path, "smb://") {
		return src.Path, nil
	}
	d.sourceMu.Lock()
	defer d.sourceMu.Unlock()
	if path := d.sources[id]; path != "" {
		return path, nil
	}
	path, e := mountModelSource(ctx, src)
	if e != nil {
		return "", fmt.Errorf("SMB model source unavailable")
	}
	d.sources[id] = path
	return path, nil
}
