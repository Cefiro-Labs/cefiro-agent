// Package monitoring serves the Go runtime's readings to the diagnostic
// server's /system/stats. The agent records no runtime metric of its own:
// /metrics serves the same readings as the Go collector's go_* families
// (docs/specs/agent-metrics.md).
package monitoring

import "runtime"

// SystemMonitor reads the Go runtime's statistics when asked; it runs nothing.
type SystemMonitor struct{}

// NewSystemMonitor returns the monitor the diagnostic server reads.
func NewSystemMonitor() *SystemMonitor { return &SystemMonitor{} }

// GetCurrentStats returns current system statistics
func (sm *SystemMonitor) GetCurrentStats() map[string]interface{} {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return map[string]interface{}{
		"goroutines": runtime.NumGoroutine(),
		"memory": map[string]interface{}{
			"heap_alloc_mb":    float64(m.HeapAlloc) / 1024 / 1024,
			"heap_sys_mb":      float64(m.HeapSys) / 1024 / 1024,
			"heap_idle_mb":     float64(m.HeapIdle) / 1024 / 1024,
			"heap_inuse_mb":    float64(m.HeapInuse) / 1024 / 1024,
			"heap_released_mb": float64(m.HeapReleased) / 1024 / 1024,
			"heap_objects":     m.HeapObjects,
			"stack_inuse_mb":   float64(m.StackInuse) / 1024 / 1024,
			"stack_sys_mb":     float64(m.StackSys) / 1024 / 1024,
			"sys_mb":           float64(m.Sys) / 1024 / 1024,
			"mallocs":          m.Mallocs,
			"frees":            m.Frees,
		},
		"gc": map[string]interface{}{
			"num_gc":          m.NumGC,
			"pause_total_ms":  float64(m.PauseTotalNs) / 1e6,
			"gc_cpu_fraction": m.GCCPUFraction,
			"next_gc_mb":      float64(m.NextGC) / 1024 / 1024,
			"last_pause_ns":   m.PauseNs[(m.NumGC+255)%256],
		},
	}
}
