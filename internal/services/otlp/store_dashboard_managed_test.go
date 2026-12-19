package otlp

import (
	"testing"
	"time"
)

func TestSelfDashboardAggregatesManagedRuntimeResources(t *testing.T) {
	st, err := OpenStore(t.TempDir(), false, 1000, 5000, 1000)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.Close()
	now := time.Now().UnixNano()
	attrs := map[string]any{"midbox.project": "default", "midbox.service": "postgres"}
	resAttrs := map[string]any{"service.name": "midbox"}

	st.AppendMetrics([]MetricRecord{
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 18.5, ResourceAttributes: resAttrs},
		{Name: "midbox.managed.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 32.0, ResourceAttributes: resAttrs},
		{Name: "midbox.managed.cpu_percent", Unit: "%", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 1.4, ResourceAttributes: resAttrs},
		{Name: "midbox.managed.processes", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 7, ResourceAttributes: resAttrs},
		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 4, Attributes: attrs, ResourceAttributes: resAttrs},
		{Name: "midbox.service.memory_bytes", Unit: "By", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 32 * 1024 * 1024, Attributes: attrs, ResourceAttributes: resAttrs},
		{Name: "midbox.service.cpu_percent", Unit: "%", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 1.4, Attributes: attrs, ResourceAttributes: resAttrs},
		{Name: "midbox.service.processes", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: now, Value: 7, Attributes: attrs, ResourceAttributes: resAttrs},
	})

	dash := st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "default", "all", 60, 10, 0)
	if got := dash.Process["midbox.managed.memory_mb"].Latest; got != 32.0 {
		t.Fatalf("managed.memory_mb = %v, want 32.0", got)
	}
	if got := dash.Process["midbox.managed.cpu_percent"].Latest; got != 1.4 {
		t.Fatalf("managed.cpu_percent = %v, want 1.4", got)
	}
	if got := dash.Process["midbox.managed.processes"].Latest; got != 7 {
		t.Fatalf("managed.processes = %v, want 7", got)
	}
	if len(dash.Services) != 1 {
		t.Fatalf("expected 1 service entry, got %d", len(dash.Services))
	}
	pg := dash.Services[0]
	if pg.MemoryBytes != 32*1024*1024 || pg.CPUPercent != 1.4 || pg.Processes != 7 {
		t.Fatalf("unexpected service managed metrics: %+v", pg)
	}
	if dash.Totals.TotalMemoryBytes != 32*1024*1024 || dash.Totals.TotalCPUPercent != 1.4 || dash.Totals.TotalProcesses != 7 {
		t.Fatalf("unexpected totals managed metrics: %+v", dash.Totals)
	}
}
