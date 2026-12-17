package workloadperf

import (
	"cmp"
	"slices"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// Rank keeps, of one source's candidates, the TopN highest by IOPS, by
// throughput and by latency (a consumer whose sides all do less than one
// operation per second has no latency), and returns their union in identity
// order (criterion 2). A dimension ranks only consumers whose value in it is
// above zero; ties are broken by identity, so the same candidates always give
// the same set. Duplicated identities keep the one with the higher IOPS.
func Rank(candidates []Consumer) []Consumer {
	byKey := make(map[string]Consumer, len(candidates))
	for _, c := range candidates {
		if prev, ok := byKey[c.key()]; ok && prev.IOPS() >= c.IOPS() {
			continue
		}
		byKey[c.key()] = c
	}
	unique := make([]Consumer, 0, len(byKey))
	for _, c := range byKey {
		unique = append(unique, c)
	}
	kept := map[string]Consumer{}
	for _, value := range []func(Consumer) (float64, bool){
		func(c Consumer) (float64, bool) { return c.IOPS(), true },
		func(c Consumer) (float64, bool) { return c.Throughput(), true },
		Consumer.Latency,
	} {
		type scored struct {
			c Consumer
			v float64
		}
		var ranked []scored
		for _, c := range unique {
			if v, ok := value(c); ok && v > 0 {
				ranked = append(ranked, scored{c, v})
			}
		}
		slices.SortFunc(ranked, func(a, b scored) int {
			if d := cmp.Compare(b.v, a.v); d != 0 {
				return d
			}
			return cmp.Compare(a.c.key(), b.c.key())
		})
		for _, s := range ranked[:min(len(ranked), wire.TopN)] {
			kept[s.c.key()] = s.c
		}
	}
	out := make([]Consumer, 0, len(kept))
	for _, c := range kept {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b Consumer) int { return cmp.Compare(a.key(), b.key()) })
	return out
}
