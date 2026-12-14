//go:build linux

package nodeagent

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func instanceProcessIdentity(pid int, argv []string) (uint64, error) {
	base := filepath.Join("/proc", strconv.Itoa(pid))
	raw, err := os.ReadFile(filepath.Join(base, "cmdline"))
	if err != nil {
		return 0, err
	}
	expected := []byte(strings.Join(argv, "\x00") + "\x00")
	if !bytes.Equal(raw, expected) {
		return 0, fmt.Errorf("instance process command line differs")
	}
	stat, err := os.ReadFile(filepath.Join(base, "stat"))
	if err != nil {
		return 0, err
	}
	end := strings.LastIndexByte(string(stat), ')')
	if end < 0 {
		return 0, fmt.Errorf("invalid process stat")
	}
	fields := strings.Fields(string(stat)[end+1:])
	if len(fields) < 20 || fields[0] == "Z" {
		return 0, fmt.Errorf("instance process exited")
	}
	return strconv.ParseUint(fields[19], 10, 64)
}
func findInstanceProcess(argv []string) (int, uint64) {
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		start, err := instanceProcessIdentity(pid, argv)
		if err == nil {
			return pid, start
		}
	}
	return 0, 0
}
