package metrics

import "github.com/prometheus/client_golang/prometheus"

// The native Ceph client's limits are process-wide and the client has no
// Collector (cmd/server injects its factory), so its two families are
// package-level, like cefiro_storage_agent_data_dropped_total. They make a wedged
// librados visible before every Ceph operation is refused as not started
// (docs/specs/ceph-admin-operations.md, criterion 19).
var (
	cephNativeSlotsInUse = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cefiro_storage_agent_ceph_native_slots_in_use",
		Help: "Native Ceph (librados, librbd) calls holding a slot now, by slot kind (operation, connect); a call keeps its slot until librados returns, even after its caller gave up.",
	}, []string{"kind"})
	cephNativeCallsAbandoned = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cefiro_storage_agent_ceph_native_calls_abandoned_total",
		Help: "Native Ceph calls whose caller stopped waiting (its deadline or a cancellation) while the call went on holding its slot.",
	})
)

// The slot kinds of cefiro_storage_agent_ceph_native_slots_in_use.
const (
	CephNativeSlotOperation = "operation"
	CephNativeSlotConnect   = "connect"
)

func init() {
	prometheus.MustRegister(cephNativeSlotsInUse, cephNativeCallsAbandoned)
}

// SetCephNativeSlotsInUse records how many slots of a kind are held.
func SetCephNativeSlotsInUse(kind string, held int) {
	cephNativeSlotsInUse.WithLabelValues(kind).Set(float64(held))
}

// CountCephNativeCallAbandoned adds one native call its caller stopped
// waiting for.
func CountCephNativeCallAbandoned() {
	cephNativeCallsAbandoned.Inc()
}
