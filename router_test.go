package router

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func newRing(t testing.TB, n int, cfg Config) *Ring {
	t.Helper()
	r := New(cfg)
	for i := 0; i < n; i++ {
		if err := r.Add(fmt.Sprintf("node-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

func TestDeterministicAndErrors(t *testing.T) {
	r := New(Config{})
	if _, err := r.Get("k"); err != ErrNoNodes {
		t.Fatalf("got %v", err)
	}
	r.Add("a")
	if r.Add("a") != ErrDuplicate {
		t.Fatal("duplicate accepted")
	}
	if r.Remove("zzz") != ErrUnknownNode || r.SetHealthy("zzz", false) != ErrUnknownNode {
		t.Fatal("unknown node accepted")
	}
	r2 := newRing(t, 5, Config{})
	r3 := newRing(t, 5, Config{})
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%d", i)
		a, _ := r2.Get(k)
		b, _ := r3.Get(k)
		if a != b {
			t.Fatal("placement not deterministic")
		}
	}
}

func owners(r *Ring, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i], _ = r.Get(fmt.Sprintf("key-%d", i))
	}
	return out
}

func moved(a, b []string) float64 {
	m := 0
	for i := range a {
		if a[i] != b[i] {
			m++
		}
	}
	return float64(m) / float64(len(a))
}

// Adding the (n+1)th node should move about 1/(n+1) of keys, and only to the new node.
func TestAddMovesAboutOneOverN(t *testing.T) {
	const keys = 100000
	r := newRing(t, 10, Config{VirtualNodes: 200})
	before := owners(r, keys)
	r.Add("node-new")
	after := owners(r, keys)
	frac := moved(before, after)
	want := 1.0 / 11
	if math.Abs(frac-want) > 0.02 {
		t.Fatalf("moved %.4f, want about %.4f", frac, want)
	}
	for i := range before {
		if before[i] != after[i] && after[i] != "node-new" {
			t.Fatalf("key moved between old nodes: %s -> %s", before[i], after[i])
		}
	}
}

func TestRemoveMovesOnlyThatNodesKeys(t *testing.T) {
	const keys = 100000
	r := newRing(t, 10, Config{VirtualNodes: 200})
	before := owners(r, keys)
	r.Remove("node-3")
	after := owners(r, keys)
	for i := range before {
		if before[i] != "node-3" && before[i] != after[i] {
			t.Fatalf("key on %s moved to %s", before[i], after[i])
		}
		if after[i] == "node-3" {
			t.Fatal("removed node still owns a key")
		}
	}
}

func TestHealthFailoverAndReturn(t *testing.T) {
	r := newRing(t, 5, Config{})
	const keys = 5000
	primary := owners(r, keys)
	r.SetHealthy("node-2", false)
	for i := 0; i < keys; i++ {
		got, err := r.GetHealthy(fmt.Sprintf("key-%d", i))
		if err != nil || got == "node-2" {
			t.Fatalf("key %d routed to %q err=%v", i, got, err)
		}
		if primary[i] != "node-2" && got != primary[i] {
			t.Fatalf("healthy node's key moved: %s -> %s", primary[i], got)
		}
	}
	r.SetHealthy("node-2", true)
	for i := 0; i < keys; i++ {
		got, _ := r.GetHealthy(fmt.Sprintf("key-%d", i))
		if got != primary[i] {
			t.Fatal("key did not return to its primary after recovery")
		}
	}
	for _, n := range r.Nodes() {
		r.SetHealthy(n, false)
	}
	if _, err := r.GetHealthy("x"); err != ErrNoNodes {
		t.Fatalf("got %v", err)
	}
	if _, _, err := r.Acquire("x"); err != ErrNoNodes {
		t.Fatalf("got %v", err)
	}
}

func TestBoundedLoadHoldsUnderSkew(t *testing.T) {
	const c = 1.25
	r := newRing(t, 8, Config{VirtualNodes: 100, LoadFactor: c})
	// Every key hashes near the same place: a hot key repeated with suffixes
	// would spread, so use one key to force a worst-case pile-up.
	const n = 8000
	for i := 0; i < n; i++ {
		if _, _, err := r.Acquire("hot-key"); err != nil {
			t.Fatal(err)
		}
	}
	limit := int64(math.Ceil(c * float64(n) / 8))
	for _, name := range r.Nodes() {
		l, _ := r.Load(name)
		if l > limit+1 {
			t.Fatalf("%s holds %d, bound is about %d", name, l, limit)
		}
	}
}

func TestUnboundedPilesUp(t *testing.T) {
	r := newRing(t, 8, Config{VirtualNodes: 100, LoadFactor: -1})
	for i := 0; i < 800; i++ {
		r.Acquire("hot-key")
	}
	max := int64(0)
	for _, n := range r.Nodes() {
		if l, _ := r.Load(n); l > max {
			max = l
		}
	}
	if max != 800 {
		t.Fatalf("expected all load on one node, max=%d", max)
	}
}

func TestReleaseAndRemoveSafe(t *testing.T) {
	r := newRing(t, 3, Config{})
	name, rel, err := r.Acquire("k")
	if err != nil {
		t.Fatal(err)
	}
	if l, _ := r.Load(name); l != 1 {
		t.Fatalf("load %d", l)
	}
	rel()
	rel() // second call is a no-op
	if l, _ := r.Load(name); l != 0 {
		t.Fatalf("load %d after release", l)
	}
	_, rel, _ = r.Acquire("k")
	r.Remove(name)
	rel() // must not panic or corrupt other nodes
	for _, n := range r.Nodes() {
		if l, _ := r.Load(n); l < 0 {
			t.Fatalf("negative load on %s", n)
		}
	}
}

func TestConcurrentChurn(t *testing.T) {
	r := newRing(t, 6, Config{VirtualNodes: 50})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				k := fmt.Sprintf("k-%d-%d", g, i)
				if _, rel, err := r.Acquire(k); err == nil {
					r.Get(k)
					rel()
				}
				if i%500 == 0 && g == 0 {
					r.SetHealthy("node-1", i%1000 != 0)
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			r.Add(fmt.Sprintf("extra-%d", i))
			r.Remove(fmt.Sprintf("extra-%d", i))
		}
	}()
	wg.Wait()
	for _, n := range r.Nodes() {
		if l, _ := r.Load(n); l != 0 {
			t.Fatalf("%s leaked load %d", n, l)
		}
	}
}
