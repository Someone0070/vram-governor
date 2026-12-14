//go:build !windows

package planner

func platformAvailableMemory() uint64 { return 0 }
