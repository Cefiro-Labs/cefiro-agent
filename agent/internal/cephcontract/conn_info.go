package cephcontract

import (
	"encoding/json"
	"log/slog"
	"slices"
)

// CephConnInfo holds the minimal connection material discovered from Rook
// (endpoints and credentials) the native client dials with.
type CephConnInfo struct {
	Namespace   string
	ClusterName string
	MonHosts    []string
	Username    string
	SecretKey   string
}

// Ready is the one usable-material predicate: monitor hosts, a user and a
// key. The manager nudges on it, the collector and the admin executor dial
// only with it, and the connectivity check records anything less as
// not_ready.
func (i CephConnInfo) Ready() bool {
	return len(i.MonHosts) > 0 && i.Username != "" && i.SecretKey != ""
}

// SameMaterial is the one definition of a material change: it compares every
// field, so the manager (whether to count and nudge) and the collector
// (whether to redial) cannot disagree, and a field added later is compared
// too (TestSameMaterialCoversEveryField). The hosts arrive sorted, so their
// order is compared as is.
func (i CephConnInfo) SameMaterial(o CephConnInfo) bool {
	return i.Namespace == o.Namespace && i.ClusterName == o.ClusterName &&
		slices.Equal(i.MonHosts, o.MonHosts) &&
		i.Username == o.Username && i.SecretKey == o.SecretKey
}

// LogValue keeps the cephx key out of every log line: a CephConnInfo passed
// to slog, at any level or nesting, logs only whether a key is present.
func (i CephConnInfo) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("namespace", i.Namespace),
		slog.String("cluster", i.ClusterName),
		slog.Int("mon_hosts", len(i.MonHosts)),
		slog.String("username", i.Username),
		slog.Bool("secret_key_set", i.SecretKey != ""),
	)
}

// String keeps the key out of fmt output (%v, %+v, %s) as well.
func (i CephConnInfo) String() string {
	return "CephConnInfo{" + i.LogValue().String() + "}"
}

// GoString keeps the key out of %#v.
func (i CephConnInfo) GoString() string { return "cephcontract." + i.String() }

// MarshalJSON writes the fields LogValue logs. slog's JSON handler resolves
// LogValue only for the attribute itself, so a map, slice or struct holding a
// CephConnInfo goes through json.Marshal, which must not carry the key either.
func (i CephConnInfo) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Namespace    string `json:"namespace"`
		Cluster      string `json:"cluster"`
		MonHosts     int    `json:"mon_hosts"`
		Username     string `json:"username"`
		SecretKeySet bool   `json:"secret_key_set"`
	}{i.Namespace, i.ClusterName, len(i.MonHosts), i.Username, i.SecretKey != ""})
}
