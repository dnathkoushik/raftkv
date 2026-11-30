# RaftKV

A Raft-replicated key-value store in C++20, built to be tested under faults.

Work in progress. What exists so far:

- `src/raft/`: the Raft core (leader election and log replication) as a
  deterministic state machine. It does no I/O and reads no clock, so the same
  inputs always produce the same outputs.
- `test/raft_test.cpp`: rule-by-rule unit tests, one per rule of Figure 2 of
  the [Raft paper](https://raft.github.io/raft.pdf).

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
