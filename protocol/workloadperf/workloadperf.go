// Package workloadperf is the contract of workload performance per consumer
// (docs/specs/workload-performance.md) that the agent's sampler and the API's
// top-consumers reads share: the capability, the series the agent ships, their
// labels and the states of a source.
package workloadperf

import "time"

// Capability is what an agent that samples workload performance advertises,
// in its capabilities answer and in the command stream's opening header (D12).
const Capability = "workload-performance-v1"

// TopN is how many consumers of each source the agent keeps per dimension and
// Ceph cluster (D4); the ranked set is their union, at most MaxRanked.
const TopN = 10

// MaxRanked is the most consumers one sample ships per source.
const MaxRanked = 3 * TopN

// SampleInterval is how often the agent samples each Ceph cluster (D5).
const SampleInterval = 30 * time.Second

// MinOpsForLatency is the operation rate under which a side's latency is not
// an average and is not shipped (D7).
const MinOpsForLatency = 1.0

// MaxLabelBytes bounds every identity label value a consumer carries.
const MaxLabelBytes = 253

// The series the agent ships (criterion 4).
const (
	MetricIOPS       = "cefiro_workload_iops"
	MetricThroughput = "cefiro_workload_throughput_bytes_per_second"
	MetricLatency    = "cefiro_workload_latency_seconds"
	MetricState      = "cefiro_workload_source_state"
)

// The labels of those series. TypeValue is the cefiro_type every one carries:
// the series of a Ceph cluster, as the manager's own.
const (
	LabelType           = "cefiro_type"
	LabelNamespace      = "cefiro_namespace"
	LabelSource         = "source"
	LabelOp             = "op"
	LabelState          = "state"
	LabelPool           = "pool"
	LabelRadosNamespace = "rados_namespace"
	LabelImage          = "image"
	LabelFilesystem     = "fs_name"
	LabelGroup          = "subvolume_group"
	LabelSubvolume      = "subvolume"

	TypeValue = "ceph-cluster"
	OpRead    = "read"
	OpWrite   = "write"
)

// The sources.
const (
	SourceRBD    = "rbd"
	SourceCephFS = "cephfs"
)

// Sources lists every source in the order the answers give them.
var Sources = []string{SourceRBD, SourceCephFS}

// The states the agent samples (D9).
const (
	StateOK                = "ok"
	StateDisabled          = "disabled"
	StateModuleDisabled    = "module_disabled"
	StateNotPermitted      = "not_permitted"
	StateNoFilesystem      = "no_filesystem"
	StateUnsupportedOutput = "unsupported_output"
	StateReadFailed        = "read_failed"
)

// The states only the API answers (criterion 14).
const (
	StateAgentUpdateNeeded = "agent_update_needed"
	StateNoRecentSample    = "no_recent_sample"
	StateUnknown           = "unknown"
)

// AgentStates are the states a state series may carry.
var AgentStates = []string{StateOK, StateDisabled, StateModuleDisabled, StateNotPermitted, StateNoFilesystem,
	StateUnsupportedOutput, StateReadFailed}
