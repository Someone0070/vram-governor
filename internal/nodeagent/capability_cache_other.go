//go:build !linux

package nodeagent

import "fmt"

func capabilityCacheFraction(string) (float64, error) {
	return 0, fmt.Errorf("mincore unavailable on this platform")
}
