# RaftKV

A Raft-replicated key-value store in C++20, built to be tested under faults.

Work in progress. What exists so far:

- `src/raft/`: the Raft core (leader election and log replication) as a
  deterministic state machine. It does no I/O and reads no clock, so the same
  inputs always produce the same outputs.
- `src/kv/`: the replicated map (get, put, append) with per-client sessions,
  so a retried command is applied exactly once.
- `src/sim/`: a deterministic simulator that runs a whole cluster and its
  clients on a virtual clock, with message loss, delay, duplication and
  reordering, partitions, and crashes that keep persisted state. It checks
  Raft's safety properties while it runs, and liveness, convergence and
  linearizability of the clients' history at the end. A failing seed replays
  exactly.
- `test/`: rule-by-rule unit tests for the core, tests for the
  linearizability checker, and simulation sweeps.

```sh
./build/raftkv_sim --seeds 1-1000            # 5 nodes, 4 clients
./build/raftkv_sim --seed 42 --trace 200      # replay one seed with a trace
```

## Build

```sh
cmake -S . -B build
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Requires CMake 3.20+ and a C++20 compiler (tested with GCC 13 and Clang 18).
GoogleTest is downloaded at configure time.

## License

MIT
