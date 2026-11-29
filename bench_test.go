package router

import (
	"fmt"
	"math"
	"testing"
)

const benchKeys = 200000

func keyName(i int) string { return fmt.Sprintf("user:%d", i) }

func BenchmarkGet(b *testing.B) {
	r := newRing(b, 20, Config{VirtualNodes: 160})
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = keyName(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(keys[i&4095])
	}
}

func BenchmarkAcquireRelease(b *testing.B) {
	r := newRing(b, 20, Config{VirtualNodes: 160, LoadFactor: 1.25})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, rel, err := r.Acquire(keyName(i & 4095))
		if err != nil {
			b.Fatal(err)
		}
		rel()
	}
}

func BenchmarkAcquireParallel(b *testing.B) {
	r := newRing(b, 20, Config{VirtualNodes: 160, LoadFactor: 1.25})
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, rel, _ := r.Acquire(keyName(i & 4095))
			rel()
			i++
		}
	})
}

// Fraction of keys that change owner when a 10 node ring gains or loses one node.
// The ideal is 1/11 = 0.0909 on add and 1/10 = 0.1000 on remove.
func BenchmarkChurn(b *testing.B) {
	for _, v := range []int{1, 10, 50, 160, 500} {
		b.Run(fmt.Sprintf("vnodes=%d", v), func(b *testing.B) {
			var addF, remF float64
			for it := 0; it < b.N; it++ {
				r := newRing(b, 10, Config{VirtualNodes: v})
				before := owners(r, benchKeys)
				r.Add("node-new")
				addF = moved(before, owners(r, benchKeys))
				r.Remove("node-new")
				r.Remove("node-4")
				remF = moved(before, owners(r, benchKeys))
			}
			b.ReportMetric(addF, "moved/add")
			b.ReportMetric(remF, "moved/remove")
		})
	}
}

// Max load divided by average load, and stddev of load / average, after
// placing benchKeys keys on 10 nodes.
func BenchmarkImbalance(b *testing.B) {
	type run struct {
		name string
		cfg  Config
	}
	var runs []run
	for _, v := range []int{1, 10, 50, 160, 500} {
		runs = append(runs, run{fmt.Sprintf("unbounded/vnodes=%d", v), Config{VirtualNodes: v, LoadFactor: -1}})
	}
	for _, c := range []float64{1.05, 1.25, 2.0} {
		runs = append(runs, run{fmt.Sprintf("bounded/c=%.2f/vnodes=160", c), Config{VirtualNodes: 160, LoadFactor: c}})
	}
	for _, rn := range runs {
		b.Run(rn.name, func(b *testing.B) {
			var maxRatio, cv float64
			for it := 0; it < b.N; it++ {
				r := newRing(b, 10, rn.cfg)
				for i := 0; i < benchKeys; i++ {
					if _, _, err := r.Acquire(keyName(i)); err != nil {
						b.Fatal(err)
					}
				}
				loads := make([]float64, 0, 10)
				var sum float64
				for _, n := range r.Nodes() {
					l, _ := r.Load(n)
					loads = append(loads, float64(l))
					sum += float64(l)
				}
				avg := sum / float64(len(loads))
				var mx, ss float64
				for _, l := range loads {
					if l > mx {
						mx = l
					}
					ss += (l - avg) * (l - avg)
				}
				maxRatio = mx / avg
				cv = sqrt(ss/float64(len(loads))) / avg
			}
			b.ReportMetric(maxRatio, "max/avg")
			b.ReportMetric(cv, "stddev/avg")
		})
	}
}

// Keys that move when one node of 10 is marked down: only that node's keys.
func BenchmarkFailoverSpread(b *testing.B) {
	r := newRing(b, 10, Config{VirtualNodes: 160})
	primary := owners(r, benchKeys)
	r.SetHealthy("node-4", false)
	counts := map[string]int{}
	down := 0
	for i := 0; i < benchKeys; i++ {
		got, _ := r.GetHealthy(keyName(i))
		if primary[i] == "node-4" {
			down++
			counts[got]++
		}
	}
	max := 0
	for _, c := range counts {
		if c > max {
			max = c
		}
	}
	b.ReportMetric(float64(down)/benchKeys, "keys-rehomed")
	b.ReportMetric(float64(max)/float64(down), "largest-share")
	for i := 0; i < b.N; i++ {
		r.GetHealthy(keyName(i & 4095))
	}
}

func sqrt(x float64) float64 { return math.Sqrt(x) }

// Half of all requests hit 5 hot keys, the rest are unique. Without a bound
// the hot keys' owners carry the spike; with one, overflow walks to neighbours.
func BenchmarkSkewed(b *testing.B) {
	for _, c := range []float64{-1, 1.25, 1.1} {
		b.Run(fmt.Sprintf("c=%.2f", c), func(b *testing.B) {
			var ratio float64
			for it := 0; it < b.N; it++ {
				r := newRing(b, 10, Config{VirtualNodes: 160, LoadFactor: c})
				for i := 0; i < benchKeys; i++ {
					k := keyName(i)
					if i%2 == 0 {
						k = fmt.Sprintf("hot-%d", i%5)
					}
					if _, _, err := r.Acquire(k); err != nil {
						b.Fatal(err)
					}
				}
				var mx, sum float64
				for _, n := range r.Nodes() {
					l, _ := r.Load(n)
					sum += float64(l)
					if float64(l) > mx {
						mx = float64(l)
					}
				}
				ratio = mx / (sum / 10)
			}
			b.ReportMetric(ratio, "max/avg")
		})
	}
}
