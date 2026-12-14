package mirroring

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestPoolNativeSchedulesAreThoseOfTheStatusTheSpecDoesNotDeclare holds what criteria 3 and 4 of
// docs/specs/mirroring-adoption.md read: the pool-level schedules Rook's status lists and the spec does not
// declare. Rook resets exactly those when the spec lists any; a namespace's or an image's are not its to reset.
func TestPoolNativeSchedulesAreThoseOfTheStatusTheSpecDoesNotDeclare(t *testing.T) {
	pool := func(spec []any, status ...any) map[string]any {
		return map[string]any{
			"spec":   map[string]any{"mirroring": map[string]any{"enabled": true, "snapshotSchedules": spec}},
			"status": map[string]any{"snapshotScheduleStatus": map[string]any{"snapshotSchedules": status}},
		}
	}
	entry := func(namespace, image string, intervals ...string) map[string]any {
		items := []any{}
		for _, i := range intervals {
			items = append(items, map[string]any{"interval": i, "start_time": ""})
		}
		return map[string]any{"pool": "images", "namespace": namespace, "image": image, "items": items}
	}
	every := func(interval string) map[string]any { return map[string]any{"interval": interval} }

	assert.Equal(t, []string{"2d", "3h"}, PoolNativeSchedules(pool(nil, entry("", "", "2d", "3h"))), "a spec with none declares none")
	assert.Empty(t, PoolNativeSchedules(pool(nil, entry("tenant-a", "", "2d"), entry("", "img-1", "5m"))), "a namespace's and an image's are not pool-level")
	assert.Equal(t, []string{"2d"}, PoolNativeSchedules(pool([]any{every("1h")}, entry("", "", "1h", "2d"))), "the spec's own are not native")
	assert.Empty(t, PoolNativeSchedules(pool([]any{every("60m")}, entry("", "", "1h"))), "the same length is the same schedule")
	assert.Empty(t, PoolNativeSchedules(map[string]any{}), "a pool with no status has none")
	assert.Equal(t, []string{"2d"}, PoolNativeSchedules(pool(nil, entry("", "", "2d", "2d", "48h"))), "each once")

	assert.Equal(t, []string{"3h"}, SchedulesNotKept([]string{"2d", "3h"}, []string{"1h", "48h"}))
	assert.True(t, SameInterval("1h", "60m"))
	assert.False(t, SameInterval("1h", "2h"))
	assert.True(t, SameInterval("odd", " odd "))
}

// TestSchedulesAreComparedByIntervalAndStartTime holds criteria 3 and 4 of docs/specs/mirroring-adoption.md: a
// schedule is the pair of its interval and its start time, and an omitted start time matches only another that is
// omitted.
func TestSchedulesAreComparedByIntervalAndStartTime(t *testing.T) {
	spec := []any{map[string]any{"interval": "24h", "startTime": "05:00:00Z"}}
	status := map[string]any{"snapshotSchedules": []any{map[string]any{"pool": "images", "items": []any{
		map[string]any{"interval": "1d", "start_time": "05:00:00"},
		map[string]any{"interval": "24h", "start_time": "17:00:00"},
		map[string]any{"interval": "24h", "start_time": ""},
	}}}}
	pool := map[string]any{"spec": map[string]any{"mirroring": map[string]any{"snapshotSchedules": spec}}, "status": map[string]any{"snapshotScheduleStatus": status}}

	assert.Equal(t, []string{"24h@05:00:00Z"}, PoolSpecSchedules(pool))
	assert.Equal(t, []string{"24h@17:00:00", "24h"}, PoolNativeSchedules(pool), "another start time, and no start time, are other schedules")

	assert.True(t, SameSchedule("1d@05:00:00Z", "24h@05:00:00"), "a time without an offset is UTC")
	assert.True(t, SameSchedule("1d@14:00:00-05:00", "1d@2026-01-01T19:00:00Z"), "a time of day matches a date and time at that time of day")
	assert.True(t, SameSchedule("1h", "60m"), "neither declares a start time")
	assert.False(t, SameSchedule("1h", "1h@00:00:00Z"), "an omitted start time matches only another omitted one")
	assert.False(t, SameSchedule("1d@2026-01-01T05:00:00Z", "1d@2026-01-02T05:00:00Z"), "two dates are two instants")
	assert.True(t, SameSchedule("1d@odd", "1d@odd"), "a start time that does not parse matches its own text")
	assert.Equal(t, []string{"1d@17:00:00Z"}, SchedulesNotKept([]string{"1d@05:00:00Z", "1d@17:00:00Z"}, []string{"24h@05:00:00Z"}))
}

// TestPoolStatusBehindSaysWhenRooksStatusCannotYetListTheSchedules holds what criteria 3 and 4 of
// docs/specs/mirroring-adoption.md need before they trust Rook's status: that it was written for the pool's
// current generation and, once the spec enables the mirroring, that Rook has reported it.
func TestPoolStatusBehindSaysWhenRooksStatusCannotYetListTheSchedules(t *testing.T) {
	pool := func(enabled bool, generation, observed float64, status map[string]any) map[string]any {
		doc := map[string]any{"metadata": map[string]any{}, "spec": map[string]any{"mirroring": map[string]any{"enabled": enabled}}, "status": map[string]any{}}
		if generation > 0 {
			doc["metadata"].(map[string]any)["generation"] = generation
		}
		for k, v := range status {
			doc["status"].(map[string]any)[k] = v
		}
		if observed > 0 {
			doc["status"].(map[string]any)["observedGeneration"] = observed
		}
		return doc
	}
	reported := map[string]any{"mirroringInfo": map[string]any{"site_name": "site-a"}}

	assert.False(t, PoolStatusBehind(pool(true, 3, 3, reported)), "a status written for the current generation")
	assert.False(t, PoolStatusBehind(pool(true, 0, 0, reported)), "no generation either side is no evidence of lag")
	assert.False(t, PoolStatusBehind(pool(true, 4, 0, reported)), "a Rook that sets no observedGeneration is not behind for it")
	assert.True(t, PoolStatusBehind(pool(true, 4, 3, reported)), "a status of an older generation")
	assert.True(t, PoolStatusBehind(pool(true, 3, 3, nil)), "the mirroring is on and Rook has reported nothing of it")
	assert.False(t, PoolStatusBehind(pool(false, 4, 3, nil)), "a pool whose mirroring is off waits for nothing")
	// Rook's check writes empty objects for a pool with no peer and no schedule: that is its report, not a wait.
	empty := map[string]any{"mirroringInfo": map[string]any{}, "mirroringStatus": map[string]any{}, "snapshotScheduleStatus": map[string]any{}}
	assert.False(t, PoolStatusBehind(pool(true, 6, 6, empty)), "a status Rook's check wrote with nothing in it")
	assert.True(t, PoolStatusBehind(pool(true, 6, 5, empty)), "an empty report of an older generation is still behind")
	assert.True(t, PoolStatusBehind(pool(true, 3, 3, map[string]any{"mirroringInfo": nil})), "a null field is no report")
	assert.False(t, PoolStatusBehind(map[string]any{}))
	assert.False(t, PoolStatusBehind(pool(true, 3, 3, map[string]any{"snapshotScheduleStatus": map[string]any{"lastChecked": "now"}})))
}
