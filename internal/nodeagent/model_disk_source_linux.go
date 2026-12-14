//go:build linux

package nodeagent

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// CIFS mounts are read-only. Credentials stay in the configured private file;
// neither its contents nor mount command diagnostics enter logs or telemetry.
func mountModelSource(ctx context.Context, src ModelSource) (string, error) {
	u, e := url.Parse(src.Path)
	if e != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("invalid source")
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		return "", fmt.Errorf("missing share")
	}
	for _, s := range parts {
		if s == ".." || s == "." {
			return "", fmt.Errorf("invalid share path")
		}
	}
	st, e := os.Stat(src.CredentialsFile)
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || strings.ContainsAny(src.CredentialsFile, ",\n\r") {
		return "", fmt.Errorf("private credentials_file required")
	}
	dir, e := os.MkdirTemp("", "fluid-model-source-")
	if e != nil {
		return "", e
	}
	cmd := exec.CommandContext(ctx, "mount", "-t", "cifs", "//"+u.Host+"/"+parts[0], dir, "-o", "ro,nosuid,nodev,noexec,credentials="+src.CredentialsFile)
	if e = cmd.Run(); e != nil {
		_ = os.Remove(dir)
		return "", fmt.Errorf("read-only SMB mount failed")
	}
	return filepath.Join(append([]string{dir}, parts[1:]...)...), nil
}
