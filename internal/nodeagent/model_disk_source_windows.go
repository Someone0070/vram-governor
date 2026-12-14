//go:build windows

package nodeagent

import (
	"bufio"
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// WNetAddConnection2W receives credentials in memory, never in a subprocess
// argv, log, error, or telemetry. The connection is temporary and deviceless.
// https://learn.microsoft.com/en-us/windows/win32/api/winnetwk/nf-winnetwk-wnetaddconnection2w
func mountModelSource(ctx context.Context, src ModelSource) (string, error) {
	if e := ctx.Err(); e != nil {
		return "", e
	}
	u, e := url.Parse(src.Path)
	if e != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("invalid SMB source")
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	for _, p := range parts {
		if p == "" || p == ".." || p == "." || strings.ContainsAny(p, "\\:") {
			return "", fmt.Errorf("invalid SMB source path")
		}
	}
	f, e := os.Open(src.CredentialsFile)
	if e != nil {
		return "", fmt.Errorf("SMB credentials file unavailable")
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Size() > 64<<10 {
		return "", fmt.Errorf("invalid SMB credentials file")
	}
	values := map[string]string{}
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		line := strings.TrimSpace(scan.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			return "", fmt.Errorf("invalid SMB credentials file")
		}
		key = strings.TrimSpace(key)
		if key != "username" && key != "password" && key != "domain" {
			return "", fmt.Errorf("invalid SMB credentials key")
		}
		values[key] = strings.TrimSpace(value)
	}
	if scan.Err() != nil || values["username"] == "" {
		return "", fmt.Errorf("invalid SMB credentials file")
	}
	user := values["username"]
	if values["domain"] != "" {
		user = values["domain"] + "\\" + user
	}
	password, e := windows.UTF16FromString(values["password"])
	if e != nil {
		return "", fmt.Errorf("invalid SMB credentials")
	}
	defer func() {
		for i := range password {
			password[i] = 0
		}
	}()
	username, e := windows.UTF16FromString(user)
	if e != nil {
		return "", fmt.Errorf("invalid SMB credentials")
	}
	remote := "\\\\" + u.Host + "\\" + parts[0]
	remoteName, e := windows.UTF16PtrFromString(remote)
	if e != nil {
		return "", fmt.Errorf("invalid SMB source")
	}
	resource := struct {
		Scope, Type, DisplayType, Usage          uint32
		LocalName, RemoteName, Comment, Provider *uint16
	}{Type: 1, RemoteName: remoteName}
	proc := windows.NewLazySystemDLL("mpr.dll").NewProc("WNetAddConnection2W")
	code, _, _ := proc.Call(uintptr(unsafe.Pointer(&resource)), uintptr(unsafe.Pointer(&password[0])), uintptr(unsafe.Pointer(&username[0])), 4)
	runtime.KeepAlive(resource)
	runtime.KeepAlive(password)
	runtime.KeepAlive(username)
	if code != 0 {
		return "", fmt.Errorf("temporary SMB connection failed")
	}
	return filepath.Join(append([]string{remote}, parts[1:]...)...), nil
}
