// Package router is a consistent hash ring with virtual nodes, bounded loads
// (Mirrokni, Thorup, Zadimoghaddam, 2016) and health-aware failover.
package router

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"sync"
	"sync/atomic"
)

var (
	ErrNoNodes     = errors.New("router: no healthy node has capacity")
	ErrUnknownNode = errors.New("router: unknown node")
	ErrDuplicate   = errors.New("router: node already present")
)

type vnode struct {
	hash uint64
	node *node
}

type node struct {
	name    string
	healthy atomic.Bool
	load    atomic.Int64
}

// Config tunes the ring.
type Config struct {
	// VirtualNodes per physical node. Default 160.
	VirtualNodes int
	// LoadFactor is the bounded-load constant c >= 1. A node may hold at most
	// ceil(c * average load). Default 1.25. Zero or less means unbounded.
	LoadFactor float64
}

// Ring is safe for concurrent use.
type Ring struct {
	cfg   Config
	mu    sync.RWMutex
	nodes map[string]*node
	ring  []vnode
	total atomic.Int64 // assigned keys across all nodes
}

// New returns an empty ring.
func New(cfg Config) *Ring {
	if cfg.VirtualNodes <= 0 {
		cfg.VirtualNodes = 160
	}
	if cfg.LoadFactor == 0 {
		cfg.LoadFactor = 1.25
	}
	return &Ring{cfg: cfg, nodes: map[string]*node{}}
}

func hash64(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return mix(h.Sum64())
}

// mix is the splitmix64 finalizer. Raw FNV-1a clusters on similar strings.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Add inserts a node, healthy by default.
func (r *Ring) Add(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[name]; ok {
		return ErrDuplicate
	}
	n := &node{name: name}
	n.healthy.Store(true)
	r.nodes[name] = n
	for i := 0; i < r.cfg.VirtualNodes; i++ {
		r.ring = append(r.ring, vnode{hash: hash64(fmt.Sprintf("%s#%d", name, i)), node: n})
	}
	sort.Slice(r.ring, func(i, j int) bool { return r.ring[i].hash < r.ring[j].hash })
	return nil
}

// Remove deletes a node and its virtual nodes. Load counted on it is dropped.
func (r *Ring) Remove(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[name]
	if !ok {
		return ErrUnknownNode
	}
	delete(r.nodes, name)
	kept := r.ring[:0]
	for _, v := range r.ring {
		if v.node != n {
			kept = append(kept, v)
		}
	}
	r.ring = kept
	r.total.Add(-n.load.Swap(0))
	return nil
}

// SetHealthy marks a node up or down without moving its ring positions, so
// keys return to it unchanged when it recovers.
func (r *Ring) SetHealthy(name string, up bool) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[name]
	if !ok {
		return ErrUnknownNode
	}
	n.healthy.Store(up)
	return nil
}

// Nodes returns the node names, sorted.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for k := range r.nodes {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (r *Ring) start(key string) int {
	h := hash64(key)
	i := sort.Search(len(r.ring), func(i int) bool { return r.ring[i].hash >= h })
	if i == len(r.ring) {
		i = 0
	}
	return i
}

// Get returns the primary owner of key, ignoring health and load. Use it for
// plain placement and for measuring churn.
func (r *Ring) Get(key string) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 {
		return "", ErrNoNodes
	}
	return r.ring[r.start(key)].node.name, nil
}

// GetHealthy returns the first healthy node clockwise from key, ignoring load.
func (r *Ring) GetHealthy(key string) (string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 {
		return "", ErrNoNodes
	}
	i := r.start(key)
	for k := 0; k < len(r.ring); k++ {
		n := r.ring[(i+k)%len(r.ring)].node
		if n.healthy.Load() {
			return n.name, nil
		}
	}
	return "", ErrNoNodes
}

// capacity is the per-node ceiling for one more assignment.
func (r *Ring) capacity(healthy int) int64 {
	if r.cfg.LoadFactor < 1 || healthy == 0 {
		return math.MaxInt64
	}
	avg := float64(r.total.Load()+1) / float64(healthy)
	return int64(math.Ceil(avg * r.cfg.LoadFactor))
}

// Acquire assigns key to the first healthy node clockwise whose load is under
// the bound, increments its load, and returns a release func that must be
// called when the work finishes.
func (r *Ring) Acquire(key string) (string, func(), error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 {
		return "", nil, ErrNoNodes
	}
	healthy := 0
	for _, n := range r.nodes {
		if n.healthy.Load() {
			healthy++
		}
	}
	if healthy == 0 {
		return "", nil, ErrNoNodes
	}
	limit := r.capacity(healthy)
	i := r.start(key)
	for k := 0; k < len(r.ring); k++ {
		n := r.ring[(i+k)%len(r.ring)].node
		if !n.healthy.Load() {
			continue
		}
		for {
			cur := n.load.Load()
			if cur >= limit {
				break
			}
			if n.load.CompareAndSwap(cur, cur+1) {
				r.total.Add(1)
				var once sync.Once
				return n.name, func() {
					once.Do(func() { n.load.Add(-1); r.total.Add(-1) })
				}, nil
			}
		}
	}
	return "", nil, ErrNoNodes
}

// Load returns the current assigned count for a node.
func (r *Ring) Load(name string) (int64, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[name]
	if !ok {
		return 0, ErrUnknownNode
	}
	return n.load.Load(), nil
}
