package kube

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestListOptions_MetaV1ListOptions(t *testing.T) {
	t.Run("maps selectors and limit", func(t *testing.T) {
		opts := ListOptions{
			LabelSelector: "app=foo",
			FieldSelector: "metadata.name=bar",
			Limit:         42,
		}
		m := opts.MetaV1ListOptions()
		assert.Equal(t, "app=foo", m.LabelSelector)
		assert.Equal(t, "metadata.name=bar", m.FieldSelector)
		assert.Equal(t, int64(42), m.Limit)
	})

	t.Run("drops the resourceVersion once a continue token is set", func(t *testing.T) {
		first := ListOptions{ResourceVersion: "10"}
		assert.Equal(t, "10", first.MetaV1ListOptions().ResourceVersion, "the first page keeps it")
		next := ListOptions{ResourceVersion: "10", Continue: "tok"}
		m := next.MetaV1ListOptions()
		assert.Equal(t, "tok", m.Continue)
		assert.Empty(t, m.ResourceVersion, "a continued page is pinned by the token alone")
	})

	t.Run("omits zero limit", func(t *testing.T) {
		lo := ListOptions{}
		m := lo.MetaV1ListOptions()
		assert.Equal(t, int64(0), m.Limit)
	})
}
