package monitoring

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSystemMonitor_GetCurrentStats(t *testing.T) {
	monitor := NewSystemMonitor()

	t.Run("should_return_current_system_stats", func(t *testing.T) {
		stats := monitor.GetCurrentStats()

		assert.NotNil(t, stats)

		// The runtime figures and nothing else.
		keys := make([]string, 0, len(stats))
		for key := range stats {
			keys = append(keys, key)
		}
		assert.ElementsMatch(t, []string{"goroutines", "memory", "gc"}, keys)

		// Verify goroutines is a reasonable number
		goroutines, ok := stats["goroutines"].(int)
		assert.True(t, ok)
		assert.Greater(t, goroutines, 0)

		// Verify memory stats structure
		memory, ok := stats["memory"].(map[string]interface{})
		assert.True(t, ok)
		assert.Contains(t, memory, "heap_alloc_mb")
		assert.Contains(t, memory, "heap_sys_mb")
		assert.Contains(t, memory, "heap_idle_mb")
		assert.Contains(t, memory, "heap_inuse_mb")
		assert.Contains(t, memory, "heap_released_mb")
		assert.Contains(t, memory, "heap_objects")
		assert.Contains(t, memory, "stack_inuse_mb")
		assert.Contains(t, memory, "stack_sys_mb")
		assert.Contains(t, memory, "sys_mb")
		assert.Contains(t, memory, "mallocs")
		assert.Contains(t, memory, "frees")

		// Verify GC stats structure
		gc, ok := stats["gc"].(map[string]interface{})
		assert.True(t, ok)
		assert.Contains(t, gc, "num_gc")
		assert.Contains(t, gc, "pause_total_ms")
		assert.Contains(t, gc, "gc_cpu_fraction")
		assert.Contains(t, gc, "next_gc_mb")
		assert.Contains(t, gc, "last_pause_ns")
	})
}
