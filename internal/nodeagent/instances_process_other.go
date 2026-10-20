//go:build !linux

package nodeagent

import "fmt"

func instanceProcessIdentity(pid int, argv []string) (uint64, error) {
	return 0, fmt.Errorf("instance process identity requires Linux /proc")
}
func findInstanceProcess(argv []string) (int, uint64) { return 0, 0 }
