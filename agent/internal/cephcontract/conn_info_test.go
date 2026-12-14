package cephcontract

import (
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func completeConnInfo() CephConnInfo {
	return CephConnInfo{
		Namespace:   "rook-ceph",
		ClusterName: "rook-ceph",
		MonHosts:    []string{"10.0.0.1:6789", "10.0.0.2:6789"},
		Username:    "client.admin",
		SecretKey:   "AQABCD==",
	}
}

// SameMaterial is the one definition of a material change that the manager
// (whether to count and nudge) and the collector (whether to redial) share
// (ceph-connection-and-collection criterion 6). Changing any field of
// CephConnInfo changes it, a field added later included: a field this test
// cannot change fails it, so the new field's comparison is decided here.
func TestSameMaterialCoversEveryField(t *testing.T) {
	base := completeConnInfo()
	clone := func() CephConnInfo {
		c := base
		c.MonHosts = slices.Clone(base.MonHosts)
		return c
	}
	require.True(t, base.SameMaterial(clone()), "a copy is the same material")
	reordered := clone()
	slices.Reverse(reordered.MonHosts)
	require.False(t, base.SameMaterial(reordered), "the hosts arrive sorted (criterion 4), so their order is compared as is")

	typ := reflect.TypeFor[CephConnInfo]()
	for i := range typ.NumField() {
		field := typ.Field(i)
		require.False(t, reflect.ValueOf(base).Field(i).IsZero(), "the base material leaves %s unset", field.Name)
		var changes map[string]func(reflect.Value)
		switch field.Type {
		case reflect.TypeFor[string]():
			changes = map[string]func(reflect.Value){
				"changed": func(v reflect.Value) { v.SetString(v.String() + "-changed") },
				"cleared": func(v reflect.Value) { v.SetString("") },
			}
		case reflect.TypeFor[[]string]():
			changes = map[string]func(reflect.Value){
				"element changed": func(v reflect.Value) { v.Index(0).SetString(v.Index(0).String() + "0") },
				"element added":   func(v reflect.Value) { v.Set(reflect.Append(v, reflect.ValueOf("10.0.0.3:6789"))) },
				"element removed": func(v reflect.Value) { v.Set(v.Slice(0, v.Len()-1)) },
				"cleared":         func(v reflect.Value) { v.Set(reflect.Zero(v.Type())) },
			}
		default:
			t.Fatalf("CephConnInfo.%s is a %s, which this test cannot change: decide how SameMaterial compares it and teach the test", field.Name, field.Type)
		}
		for name, change := range changes {
			changed := clone()
			change(reflect.ValueOf(&changed).Elem().Field(i))
			require.False(t, base.SameMaterial(changed), "%s %s", field.Name, name)
			require.False(t, changed.SameMaterial(base), "%s %s", field.Name, name)
		}
	}
}

// Ready is the one usable-material predicate (criterion 5): monitor hosts, a
// user and a key; the namespace and the cluster name do not decide it.
func TestReadyNeedsHostsUserAndKey(t *testing.T) {
	require.True(t, completeConnInfo().Ready())
	for name, spoil := range map[string]func(*CephConnInfo){
		"no hosts": func(i *CephConnInfo) { i.MonHosts = nil },
		"no user":  func(i *CephConnInfo) { i.Username = "" },
		"no key":   func(i *CephConnInfo) { i.SecretKey = "" },
	} {
		info := completeConnInfo()
		spoil(&info)
		require.False(t, info.Ready(), name)
	}
	info := completeConnInfo()
	info.Namespace, info.ClusterName = "", ""
	require.True(t, info.Ready(), "the namespace and the cluster name do not decide readiness")
}
