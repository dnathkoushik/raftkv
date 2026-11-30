# RaftKV

[![CI](https://github.com/dnathkoushik/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/dnathkoushik/raftkv/actions/workflows/ci.yml)

A key-value store replicated with [Raft](https://raft.github.io/raft.pdf),
written in C++20 and built to be tested under faults. The Raft core is a
deterministic state machine, so a simulator can run whole clusters on a
virtual clock and inject faults: lost, delayed, duplicated and reordered
messages, partitions, and crashes. It checks every run for Raft's safety
properties and for linearizability. A mutation suite then injects eight
known Raft bugs one at a time to check that the tests catch them.

## What is implemented

- **Leader election** with randomised timeouts, a vote and term persisted
  before any reply, and vote requests retried while a candidate.
- **Log replication** with the conflict-term hint, so a lagging follower
  catches up a term at a time rather than one entry at a time. A leader only
  counts replicas for entries of its own term (the paper's Figure 8 rule),
  and every new leader appends a no-op entry.
- **A key-value state machine** (get, put, append) with per-client sessions.
  A retried command is applied once even if it reaches the log twice.
- **Linearizable reads.** Every read goes through the log, so a deposed
  leader cannot serve a stale value.
- **Durable storage:** an append-only log of CRC-checked records, batched
  `fdatasync`, an atomically replaced vote file, and recovery from a torn
  tail.
- **A TCP server and a CLI.** The server is a single-threaded `poll()` loop
  that makes state durable before sending anything that depends on it.

Not implemented: snapshots and log compaction (the log grows forever and
a restarted node replays it from the start), membership changes, pre-vote,
leader leases and ReadIndex, TLS, IPv6, and any performance work. There
are no throughput or latency numbers here.

## How it is tested

### The simulator

`src/sim/cluster.cpp` runs real `kv::Server` replicas and clients on a
virtual millisecond clock. All of its randomness comes from one seed, so
each seed is one reproducible run. In each run:

- messages take 1–20 ms; 2% are dropped and 1% delivered twice;
- the cluster is partitioned, often with the leader cut off alone;
- nodes crash and restart with their persisted state, some within
  milliseconds so the restart lands inside an election;
- each node's clock runs up to 10% fast or slow;
- with `--crash-after-transition P`, a node also crashes right after it
  changes term, vote, role or commit index, half the time before its
  messages leave.

While running it checks **election safety** (one leader per term),
**leader completeness** (a new leader holds every entry anyone has
applied), **state machine safety** (no two nodes apply different entries
at one index) and **log matching**. After a fault-free settling period it
checks **liveness** (every client operation returned), **convergence**
(every node holds the same map) and **linearizability** of the clients'
history. The last check is Wing and Gong's search with Lowe's cache, the
approach [Porcupine](https://github.com/anishathalye/porcupine) uses, run
per key.

On a laptop with a Ryzen 5 5600H (6 cores, 12 threads):

| Command | Seeds failed | Operations checked | Crashes | Partitions | Wall time |
|---|---|---|---|---|---|
| `raftkv_sim --seeds 1-1000` (5 nodes) | 0 | 969,850 | 9,823 | 5,124 | 3.5 s |
| `raftkv_sim --seeds 1-1000 --nodes 3` | 0 | 836,441 | 9,648 | 5,183 | 1.6 s |
| `raftkv_sim --seeds 1-1000 --crash-after-transition 0.2 --max-entries 1` | 0 | 149,202 | 280,584 | 5,105 | 1.6 s |

A failing seed replays exactly: `raftkv_sim --seed 205 --trace 200` prints
the last 200 events before the failure.

### Mutation testing: does the simulator catch real bugs?

A simulator that never fails proves nothing on its own.
`test/mutation/run_mutants.py` applies one known mistake at a time to a
copy of the source. It then runs the simulator over seeds 1–1000 in three
configurations, and the unit tests. These are the results. CI runs the
same script and gets the same counts, because every seed replays
identically on any machine:

| Injected bug | Simulator, default | One entry per append | + crash after transition | Unit tests |
|---|---|---|---|---|
| Leader commits an old-term entry by counting replicas (Figure 8) | 0 | 0 | **5** seeds fail | caught |
| Votes granted without the up-to-date log check | **920** | **968** | **1000** | caught |
| Vote not persisted, so a restarted node can vote twice in a term | 0 | 0 | **80** | caught |
| Follower appends without checking `prevLogTerm` | **653** | **693** | **970** | caught |
| Follower commits past the entries the leader vouched for | 0 | 0 | 0 | caught |
| A delayed AppendEntries truncates newer matching entries | **1000** | **1000** | **1000** | caught |
| No client deduplication (retries applied twice) | **158** | **498** | **672** | caught |
| Leader serves reads from its own map | **509** | **521** | **922** | caught |

The table shows what the simulator needed in order to find each bug:

- **The new leader's no-op hides the Figure 8 bug.** An inherited entry and
  the no-op usually reach a follower in the same message, so a majority
  never holds one without the other. The bug only shows when batches are
  split and the leader crashes inside a one-round-trip window.
- **A forgotten vote only matters** if the node restarts in the middle of
  the same election. Random crashes almost never land there; crashes
  timed to state changes do.
- **The unbounded follower commit appears unreachable in this design.**
  Heartbeats always carry entries up to the leader's last index, and the
  conflict hint never moves `nextIndex` below a stale suffix. So no
  follower ever holds entries the leader has not checked while the leader
  reports them as committed. Its unit test still catches it.

### Other tests

- **66 GoogleTest cases.** Each Raft rule gets a test that builds exactly that
  situation. The linearizability checker is tested on hand-made histories
  and on random ones that are linearizable by construction. The codecs are
  fed truncated and corrupt input. The storage is reopened after torn and
  corrupted writes.
- **`test/e2e/cluster_test.sh`** starts three real server processes. It
  kills each one in turn with `SIGKILL` while writing, then restarts all
  three at once, and checks that every value survives.
- **CI** builds with GCC and with Clang, and again with ASan and UBSan, then
  runs everything above.

## Design

```
            tick() / step(msg) / propose(cmd)          takeReady()
  driver ─────────────────────────────────────▶ RaftNode ─────────▶ messages to send,
    │                                              │                 newly committed entries
    │                                              ▼
    │                                           Storage (term, vote, log)
    │
    ├── sim::Simulation   virtual clock, seeded faults, invariant checks
    └── net::Runtime      poll() loop over TCP, FileStorage, sync before send
```

- **`raft::RaftNode`** does no I/O and reads no clock; time is a `tick()`
  call. The same inputs always give the same outputs, so the simulator and
  the TCP server drive the same code.
- **`kv::Server`** wraps a node and the state machine, and answers clients
  once their command is applied. A follower replies with the leader it last
  heard from.
- **Persistence order.** `RaftNode` writes every change through to
  `Storage` before producing a message that depends on it. `FileStorage`
  buffers log appends, and `net::Runtime` calls `sync()` once per loop
  iteration before sending anything, so one `fdatasync` covers a batch.
- **Randomness** comes from SplitMix64 rather than `<random>`
  distributions, whose output differs between libstdc++ and libc++. A seed
  therefore reproduces on either compiler.

## Build and run

```sh
cmake -S . -B build
cmake --build build --parallel
ctest --test-dir build --output-on-failure      # unit tests, simulator sweeps, e2e

cmake -S . -B build-asan -DRAFTKV_SANITIZE=ON    # the sanitizer build CI runs
```

Requires CMake 3.20+, a C++20 compiler (GCC 13 and Clang 18 are tested)
and Linux. GoogleTest is downloaded at configure time.

A three-node cluster on one machine:

```sh
C=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for i in 1 2 3; do ./build/raftkv_server --id $i --cluster $C --data data/$i & done
./build/raftkv_cli --cluster $C put greeting hello
./build/raftkv_cli --cluster $C append greeting ", world"
./build/raftkv_cli --cluster $C get greeting          # hello, world
```

## Layout

```
src/raft/   RaftNode, Storage, MemoryStorage, FileStorage
src/kv/     commands, the state machine, kv::Server
src/sim/    the simulator and the linearizability checker
src/net/    wire format and the TCP runtime
tools/      raftkv_server, raftkv_cli, raftkv_sim
test/       unit tests, mutation/run_mutants.py, e2e/cluster_test.sh
```

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable
  Consensus Algorithm*, USENIX ATC 2014.
- Jeannette Wing and Chun Gong, *Testing and Verifying Concurrent Objects*,
  1993; Gavin Lowe, *Testing for Linearizability*, 2017.
- Anish Athalye, [Porcupine](https://github.com/anishathalye/porcupine), a
  linearizability checker.
- The FoundationDB team, *Simulation and Testing*, on deterministic
  simulation.

## License

MIT
