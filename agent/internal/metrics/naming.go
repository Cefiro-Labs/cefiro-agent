package metrics

import (
	"fmt"
	"regexp"
	"strings"
)

// Kind is the metric type a name is validated against.
type Kind int

const (
	KindCounter Kind = iota
	KindGauge
	KindHistogram
)

const namePrefix = "cefiro_storage_agent_"

var namePattern = regexp.MustCompile(`^cefiro_storage_agent_[a-z][a-z0-9]*(_[a-z0-9]+)+$`)

// subsystems is the closed list of <subsystem> segments.
var subsystems = []string{"command", "connection", "ceph", "reporting", "discover", "retry", "health"}

// agentWide families carry no subsystem.
var agentWide = map[string]Kind{
	"cefiro_storage_agent_errors_total":       KindCounter,
	"cefiro_storage_agent_panics_total":       KindCounter,
	"cefiro_storage_agent_data_dropped_total": KindCounter,
}

// ValidateName reports whether name follows the agent's naming convention for
// its kind: cefiro_storage_agent_<subsystem>_<name>[_<unit>], counters ending in
// _total, histograms in _seconds, gauges never in _total.
func ValidateName(name string, kind Kind) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("metric %q: want %s<subsystem>_<name> in lowercase snake case", name, namePrefix)
	}
	if want, ok := agentWide[name]; ok {
		if want != kind {
			return fmt.Errorf("metric %q: wrong kind for an agent-wide family", name)
		}
		return nil
	}
	rest := strings.TrimPrefix(name, namePrefix)
	known := false
	for _, s := range subsystems {
		if strings.HasPrefix(rest, s+"_") {
			known = true
			break
		}
	}
	if !known {
		return fmt.Errorf("metric %q: subsystem must be one of %v", name, subsystems)
	}
	total := strings.HasSuffix(name, "_total")
	switch kind {
	case KindCounter:
		if !total {
			return fmt.Errorf("metric %q: a counter ends in _total", name)
		}
	case KindHistogram:
		if !strings.HasSuffix(name, "_seconds") {
			return fmt.Errorf("metric %q: a histogram ends in its unit, _seconds", name)
		}
	case KindGauge:
		if total {
			return fmt.Errorf("metric %q: a gauge never ends in _total", name)
		}
	}
	return nil
}
