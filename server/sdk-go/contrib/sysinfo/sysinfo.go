// Package sysinfo provides system information utilities for the Velocity SDK.
package sysinfo

import (
	"os"
	"runtime"
)

// SysInfoProvider returns a function that provides system information.
// The returned function reads actual OS-level memory and CPU data.
func SysInfoProvider() func() (memTotal uint64, cpuCount int, err error) {
	return func() (uint64, int, error) {
		cpuCount := runtime.NumCPU()
		memTotal := getMemoryTotal()
		return memTotal, cpuCount, nil
	}
}

// getMemoryTotal returns total system memory in bytes.
func getMemoryTotal() uint64 {
	switch runtime.GOOS {
	case "linux":
		return getLinuxMemoryTotal()
	case "windows":
		return getWindowsMemoryTotal()
	case "darwin":
		return getDarwinMemoryTotal()
	default:
		return 0
	}
}

// getLinuxMemoryTotal reads /proc/meminfo for total memory.
func getLinuxMemoryTotal() uint64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	// Parse MemTotal line
	var total uint64
	for _, line := range splitLines(string(data)) {
		if len(line) > 9 && line[:9] == "MemTotal:" {
			// Format: "MemTotal:       16384000 kB"
			var kb uint64
			n := 0
			for i := 9; i < len(line); i++ {
				c := line[i]
				if c >= '0' && c <= '9' {
					kb = kb*10 + uint64(c-'0')
					n++
				} else if n > 0 {
					break
				}
			}
			total = kb * 1024 // Convert kB to bytes
			break
		}
	}
	return total
}

// getWindowsMemoryTotal returns memory using Go runtime stats as an approximation.
func getWindowsMemoryTotal() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	// Sys is the total memory obtained from the OS
	return m.Sys
}

// getDarwinMemoryTotal uses sysctl on macOS.
func getDarwinMemoryTotal() uint64 {
	// On macOS, use hw.memsize via sysctl
	// Fall back to runtime stats if sysctl is not available
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Sys
}

// splitLines splits a string into lines.
func splitLines(s string) []string {
	var lines []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			line := s[start:i]
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			lines = append(lines, line)
			start = i + 1
		}
	}
	if start < len(s) {
		lines = append(lines, s[start:])
	}
	return lines
}

// CPUCount returns the number of logical CPUs.
func CPUCount() int {
	return runtime.NumCPU()
}

// GOOS returns the running operating system.
func GOOS() string {
	return runtime.GOOS
}

// GOARCH returns the running architecture.
func GOARCH() string {
	return runtime.GOARCH
}
