package eventbased

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"math"
)

// -1 is internal unknown, distinct from an explicitly observed/configured zero.
func knownCount(obj map[string]interface{}, keys ...string) int {
	raw, found, err := unstructured.NestedFieldNoCopy(obj, keys...)
	if err != nil || !found {
		return -1
	}
	switch value := raw.(type) {
	case int:
		if value >= 0 && value <= math.MaxInt32 {
			return value
		}
	case int64:
		if value >= 0 && value <= math.MaxInt32 {
			return int(value)
		}
	case float64:
		if value >= 0 && value <= math.MaxInt32 && math.Trunc(value) == value {
			return int(value)
		}
	}
	return -1
}

// workloadReadiness is a Deployment's or DaemonSet's (ready, desired) counts,
// -1 where unknown. A Deployment's desired count is spec.replicas: an explicit
// scale to zero stays zero, and an old observed replica count never stands in
// for a missing one.
func workloadReadiness(obj map[string]interface{}, daemonSet bool) [2]int {
	desired := knownCount(obj, "spec", "replicas")
	readyField := "readyReplicas"
	if daemonSet {
		desired = knownCount(obj, "status", "desiredNumberScheduled")
		readyField = "numberReady"
	}
	if generation := knownCount(obj, "metadata", "generation"); generation > 0 && knownCount(obj, "status", "observedGeneration") < generation {
		return [2]int{-1, desired}
	}
	status, exists, _ := unstructured.NestedMap(obj, "status")
	if !exists || len(status) == 0 {
		return [2]int{-1, desired}
	}
	ready := knownCount(obj, "status", readyField)
	// Kubernetes omits zero-valued readiness counters. An existing observed
	// status can therefore establish zero; malformed present values cannot.
	if _, present := status[readyField]; !present {
		ready = 0
	}
	return [2]int{ready, desired}
}

func readinessHealth(workloads [][2]int) string {
	if len(workloads) == 0 {
		return "None"
	}
	allReady, anyReady := true, false
	for _, rt := range workloads {
		if rt[0] < 0 || rt[1] < 0 {
			return ""
		}
		// A surge in one workload cannot compensate for another that is down.
		allReady = allReady && rt[1] > 0 && rt[0] >= rt[1]
		anyReady = anyReady || (rt[1] > 0 && rt[0] > 0)
	}
	if allReady {
		return "Healthy"
	}
	if anyReady {
		return "Degraded"
	}
	return "Down"
}
