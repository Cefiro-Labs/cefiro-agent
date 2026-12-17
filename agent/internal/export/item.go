// Package export sends a copy of the metrics and logs the agent ships to Cefiro to the external destinations the
// API configured (docs/specs/telemetry-export.md): per destination a filter, a label transformation, a bounded
// queue and one sender. Offering never blocks the producers, and nothing is written to disk.
package export

import (
	"math"
	"sort"
	"strings"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

// label is one name and value of an item, after the destination's transformation.
type label struct{ name, value string }

// sample is one value of a series; the timestamp is in milliseconds, as the scraper appends it.
type sample struct {
	value     float64
	timestamp int64
}

// logSource is the namespace, pod and container a log entry came from, as the agent read them. The label rules
// never touch it: the json line format of a loki destination carries these values (criterion 29), and only an
// item for such a destination holds it.
type logSource struct{ namespace, pod, container string }

// item is one series or one log entry queued for a destination. labels are sorted by name.
type item struct {
	labels  []label
	samples []sample  // a series
	nanos   int64     // a log entry: its timestamp
	line    string    // a log entry: its text
	source  logSource // a log entry for a loki json destination: where it came from, before the label rules
	size    int       // what it counts against the queue's byte bound
}

func (it item) label(name string) string {
	for _, l := range it.labels {
		if l.name == name {
			return l.value
		}
	}
	return ""
}

// transform applies a destination's label rules in the order drop, rename, add: a dropped label is absent, a
// renamed one keeps its value under the new name, an added label replaces one of the same name, and __name__ is
// never touched (criterion 25). The result is sorted by name with one label per name.
func transform(labels []label, rules telemetryexport.Labels) []label {
	byName := make(map[string]string, len(labels)+len(rules.Add))
	renamed := make([]label, 0, len(rules.Rename))
	for _, l := range labels {
		if l.name == telemetryexport.NameLabel {
			byName[l.name] = l.value
			continue
		}
		if contains(rules.Drop, l.name) {
			continue
		}
		if to, ok := rules.Rename[l.name]; ok && to != telemetryexport.NameLabel {
			renamed = append(renamed, label{to, l.value})
			continue
		}
		byName[l.name] = l.value
	}
	// Renamed labels land after the untouched ones so the outcome of a rename onto an existing name does not
	// depend on the order the labels arrive in.
	for _, l := range renamed {
		byName[l.name] = l.value
	}
	for name, value := range rules.Add {
		if name != telemetryexport.NameLabel {
			byName[name] = value
		}
	}
	out := make([]label, 0, len(byName))
	for name, value := range byName {
		out = append(out, label{name, value})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// acceptSeries reports whether a metrics destination takes the series: its name matches an include glob (or none
// is set) and no exclude glob, and its job is one of the jobs (or none is set) and not an excluded one
// (criterion 23).
func acceptSeries(f telemetryexport.MetricFilter, name, job string) bool {
	if !matchAny(f.Include, name) {
		return false
	}
	if len(f.Exclude) > 0 && matchAny(f.Exclude, name) {
		return false
	}
	if contains(f.ExcludeJobs, job) {
		return false
	}
	return len(f.Jobs) == 0 || contains(f.Jobs, job)
}

// acceptEntry reports whether a logs destination takes the entry: its namespace, pod and container each match
// their list (or the list is empty) and none matches its exclusion list, and its line contains one of the required substrings (or none is set) and
// none of the excluded ones (criterion 24).
func acceptEntry(f telemetryexport.LogFilter, e *pb.LogEntry) bool {
	if !matchAny(f.Namespaces, e.GetNamespace()) || !matchAny(f.Pods, e.GetPod()) ||
		!matchAny(f.Containers, e.GetContainer()) {
		return false
	}
	if excluded(f.ExcludeNamespaces, e.GetNamespace()) || excluded(f.ExcludePods, e.GetPod()) || excluded(f.ExcludeContainers, e.GetContainer()) {
		return false
	}
	line := e.GetLine()
	for _, s := range f.Excludes {
		if strings.Contains(line, s) {
			return false
		}
	}
	if len(f.Contains) == 0 {
		return true
	}
	for _, s := range f.Contains {
		if strings.Contains(line, s) {
			return true
		}
	}
	return false
}

// excluded reports whether s matches one of the exclusion globs; an empty list excludes nothing.
func excluded(patterns []string, s string) bool {
	return len(patterns) > 0 && matchAny(patterns, s)
}

// withAgent is the source labels with the agent's own label (D16, criterion 41): a source label named cefiro_agent
// is dropped, so no scrape target speaks for an agent, and with a name the agent's label takes its place. With no
// name yet there is no label, never an empty one. The destination's rules run after it, so they drop, rename or
// replace it as any label; the filters ran before, on the source alone.
func withAgent(labels []label, agent string) []label {
	out := labels[:0]
	for _, l := range labels {
		if l.name != telemetryexport.AgentLabel {
			out = append(out, l)
		}
	}
	if agent != "" {
		out = append(out, label{telemetryexport.AgentLabel, agent})
	}
	return out
}

// seriesItem is the item of a series for a destination, or false when its filter refuses it or it has no sample.
// agent is the agent's name, the value of its cefiro_agent label ("" before any apply named it).
func seriesItem(d telemetryexport.Destination, agent string, ts *pb.TimeSeries) (item, bool) {
	if len(ts.GetSamples()) == 0 {
		return item{}, false
	}
	labels := make([]label, 0, len(ts.GetLabels())+1)
	name, job := "", ""
	for _, l := range ts.GetLabels() {
		switch l.GetName() {
		case telemetryexport.NameLabel:
			name = l.GetValue()
		case telemetryexport.JobLabel:
			job = l.GetValue()
		}
		labels = append(labels, label{l.GetName(), l.GetValue()})
	}
	if name == "" || !acceptSeries(d.Metrics, name, job) {
		return item{}, false
	}
	it := item{labels: transform(withAgent(labels, agent), d.Labels), samples: make([]sample, 0, len(ts.GetSamples()))}
	for _, s := range ts.GetSamples() {
		v := s.GetValue()
		if d.Kind == telemetryexport.KindOTLP && (math.IsNaN(v) || math.IsInf(v, 0)) {
			continue
		}
		it.samples = append(it.samples, sample{v, s.GetTimestamp()})
	}
	it.size = 16*len(it.samples) + labelBytes(it.labels)
	return it, len(it.samples) > 0
}

// entryItem is the item of a log entry for a destination, or false when its filter refuses it. agent is the agent's
// name, the value of its cefiro_agent label ("" before any apply named it).
func entryItem(d telemetryexport.Destination, agent string, e *pb.LogEntry) (item, bool) {
	if e == nil || !acceptEntry(d.Logs, e) {
		return item{}, false
	}
	labels := transform(withAgent([]label{{telemetryexport.LabelNamespace, e.GetNamespace()}, {telemetryexport.LabelPod, e.GetPod()},
		{telemetryexport.LabelContainer, e.GetContainer()}}, agent), d.Labels)
	it := item{labels: labels, nanos: e.GetTimestampNanos(), line: e.GetLine()}
	it.size = 16 + len(it.line) + labelBytes(labels)
	if d.Kind == telemetryexport.KindLoki && d.Format.LogLine == telemetryexport.LogLineJSON {
		// Only the json line format reads the source; the other destinations neither keep nor are charged for it.
		it.source = logSource{e.GetNamespace(), e.GetPod(), e.GetContainer()}
		it.size += len(it.source.namespace) + len(it.source.pod) + len(it.source.container)
	}
	return it, true
}

func labelBytes(labels []label) int {
	n := 0
	for _, l := range labels {
		n += len(l.name) + len(l.value) + 4
	}
	return n
}

// match reports whether s matches a glob whose only metacharacter is '*' (any run of characters, the empty one
// included). It runs in O(len(pattern)*len(s)) at worst and allocates nothing.
func match(pattern, s string) bool {
	p, i, star, mark := 0, 0, -1, 0
	for i < len(s) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			star, mark = p, i
			p++
		case p < len(pattern) && pattern[p] == s[i]:
			p++
			i++
		case star >= 0:
			mark++
			p, i = star+1, mark
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// matchAny reports whether s matches one of the globs; an empty list matches everything.
func matchAny(patterns []string, s string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, pattern := range patterns {
		if match(pattern, s) {
			return true
		}
	}
	return false
}
