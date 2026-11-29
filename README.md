# shard-router

A consistent hash ring in Go with virtual nodes, bounded loads and health-aware failover. No dependencies.

## Design

- Each node is placed on a 64-bit ring at `VirtualNodes` positions (default 160). Keys hash with FNV-1a plus a splitmix64 finalizer, since raw FNV clusters on similar strings.
- `Get(key)` returns the primary owner: the first virtual node clockwise from the key. It ignores health and load, so it is the right call for placement and churn measurement.
- `GetHealthy(key)` walks clockwise to the first healthy node. Marking a node down does not touch its ring positions, so its keys come back unchanged when it recovers, and keys of healthy nodes never move.
- `Acquire(key)` adds bounded loads (Mirrokni, Thorup, Zadimoghaddam, "Consistent Hashing with Bounded Loads", 2016). A node may hold at most `ceil(c * (assigned + 1) / healthyNodes)` assignments, `c` being `LoadFactor` (default 1.25). A full node is skipped and the walk continues clockwise. It returns a release function, safe to call twice or after the node was removed.
- A single `RWMutex` guards the ring layout. Node load and health are atomics.

### Trade-offs

- `Acquire` sums node loads on each call to get the average, so it is O(nodes). Fine for tens of nodes, wasteful for thousands.
- A bounded walk can send a key somewhere other than its primary, so the same key may land on different nodes at different moments. Use `Acquire` for work that is placed while it runs (connections, jobs), and `Get` for data that has a home.
- Rebuilding the ring on `Add` sorts all virtual nodes, O(V log V). Membership changes are rare, lookups are not.

## Usage

```go
r := router.New(router.Config{VirtualNodes: 160, LoadFactor: 1.25})
r.Add("db-1"); r.Add("db-2"); r.Add("db-3")
owner, _ := r.Get("user:42")
node, release, err := r.Acquire("user:42")
defer release()
r.SetHealthy("db-2", false)
```

## Tests

```
go vet ./...
go test -race -count=1 ./...
```

Tests check: deterministic placement, that adding a node moves about 1/(n+1) of keys and only onto the new node, that removing a node moves only its own keys, failover and return to the same primary on recovery, the load bound under a single hot key, that an unbounded ring piles everything on one node, release and remove safety, and concurrent acquire, health flips and membership changes under the race detector.

## Benchmarks

Machine: Apple M1 Max, 10 cores, macOS, Go 1.27.1.
Commands: `go test -bench 'Get|Acquire' -benchtime=1s -run xxx` and `go test -bench 'Churn|Imbalance|Failover|Skewed' -benchtime=3x -run xxx`.
The distribution benchmarks place 200,000 keys on 10 nodes and are deterministic for a given hash, so they are one sample per configuration, not an average over seeds.

Lookup cost, 20 nodes, 160 vnodes:

| Benchmark | ns/op |
|---|---|
| `Get` | 67.1 |
| `Acquire` + release | 454.9 |
| `Acquire` + release, parallel on 10 cores | 256.0 |

Keys that change owner when one node is added to or removed from a 10 node ring (ideal: 0.0909 on add, 0.1000 on remove):

| vnodes | moved on add | moved on remove |
|---|---|---|
| 1 | 0.0330 | 0.1060 |
| 10 | 0.0916 | 0.1056 |
| 50 | 0.0899 | 0.0996 |
| 160 | 0.0898 | 0.0837 |
| 500 | 0.0882 | 0.1022 |

A naive `hash(key) % n` would move about 0.91 of keys on the same add. With 1 vnode the ring is lopsided, so the new node happens to own a small arc and the numbers say little. The removal at 160 vnodes was 0.0837 because node-4 owned less than its share on this ring, see its imbalance below.

Load imbalance with no bound (10 nodes, unique keys):

| vnodes | max / avg | stddev / avg |
|---|---|---|
| 1 | 1.590 | 0.3713 |
| 10 | 1.470 | 0.1827 |
| 50 | 1.146 | 0.0883 |
| 160 | 1.128 | 0.1192 |
| 500 | 1.033 | 0.0242 |

Bounded loads on that same ring (160 vnodes, unique keys): `c=1.05` gives max/avg 1.050, `c=1.25` gives 1.127, `c=2.00` gives 1.128. With `c` at or above the natural imbalance the bound never triggers, so the last two equal the unbounded run.

Skewed traffic (half of requests go to 5 hot keys, 10 nodes, 160 vnodes):

| LoadFactor | max / avg |
|---|---|
| unbounded | 1.569 |
| 1.25 | 1.250 |
| 1.10 | 1.100 |

Failover with one of 10 nodes down: 0.0837 of keys are rehomed, and the largest single receiver takes 0.1255 of them (an even spread over 9 nodes would be 0.111).

## License

MIT
