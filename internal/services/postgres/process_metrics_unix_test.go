//go:build !windows

package postgres

import "testing"

func TestParseProcessTreePSAggregatesPGIDAndChildren(t *testing.T) {
	raw := `
    1     0     1  19712   0.4
 5000   100  5000  16384   0.6
 5001  5000  5000   8192   0.2
 5002  5000  5000   4096   0.1
 5003  5001  5099   2048   0.3
 9999     1  9999  65536   5.0
`
	usage := parseProcessTreePS(raw, 5000)
	wantMem := int64(16384+8192+4096+2048) * 1024
	if usage.MemoryBytes != wantMem {
		t.Fatalf("MemoryBytes = %d, want %d", usage.MemoryBytes, wantMem)
	}
	if usage.CPUPercent != 1.2 {
		t.Fatalf("CPUPercent = %.1f, want 1.2", usage.CPUPercent)
	}
	if usage.ProcessCount != 4 {
		t.Fatalf("ProcessCount = %d, want 4", usage.ProcessCount)
	}

	if empty := parseProcessTreePS(raw, 77777); empty.ProcessCount != 0 || empty.MemoryBytes != 0 {
		t.Fatalf("expected empty usage for unknown pid, got %+v", empty)
	}
}
