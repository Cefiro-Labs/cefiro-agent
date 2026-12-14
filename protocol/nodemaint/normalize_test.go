package nodemaint

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// Normalize gives every list of a status, and of its drain, an array: the one
// function the agent and the API share, so a list added to Status or Drain
// that Normalize forgets fails here rather than reaching the UI as null.
func TestNormalizeGivesEveryListAnArray(t *testing.T) {
	s := (&Status{Drain: &Drain{}}).Normalize()
	for _, v := range []reflect.Value{reflect.ValueOf(*s), reflect.ValueOf(*s.Drain)} {
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).Kind() == reflect.Slice {
				require.False(t, v.Field(i).IsNil(), "%s.%s stays null", v.Type().Name(), v.Type().Field(i).Name)
			}
		}
	}
	// A status without a drain keeps none.
	require.Nil(t, (&Status{}).Normalize().Drain)
	// Lists that hold something are left as they are.
	kept := (&Status{Blockers: []string{"b"}}).Normalize()
	require.Equal(t, []string{"b"}, kept.Blockers)
}
