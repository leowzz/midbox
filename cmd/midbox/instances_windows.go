//go:build windows

package main

import "context"

// scanOSMidboxProcesses is a no-op on Windows; discovery relies cleanly on the per-user registry
// combined with QueryFullProcessImageNameW verification in processIsMidbox.
func scanOSMidboxProcesses(_ context.Context) []osProcessInfo {
	return nil
}

// lookupProcessCWDs is a no-op on Windows; WorkDir is recorded in the per-user registry at launch.
func lookupProcessCWDs(_ context.Context, _ []int) map[int]string {
	return nil
}
