// src/sim/cluster.hpp
//
// A deterministic simulation of a RaftKV cluster and its clients.
//
// Real kv::Server instances (and so real RaftNodes) run on a simulated
// network driven by one seeded random generator and a discrete event queue
// with a virtual millisecond clock. The network delays, drops, duplicates and
// reorders messages; the fault schedule partitions the cluster and crashes
// and restarts nodes, keeping their persisted state. Each node's clock runs
// up to 10% fast or slow. The same seed always replays the same run, so any
// failure can be reproduced and stepped through.
//
// Checked while the run is going:
//   election safety     at most one leader per term;
//   leader completeness a node that becomes leader holds every entry that
//                       any node has applied;
//   state machine safety no two nodes apply different entries at one index;
//   log matching        (every 500 ms) two logs that agree on the term at
//                       some index agree on every entry up to it;
//   plus every RAFT_INVARIANT inside the core.
//
// Checked at the end, after a fault-free settling period:
//   liveness            every client operation has returned;
//   convergence         every node has applied the same entries and holds
//                       the same map;
//   linearizability     the clients' history passes checkLinearizable.

#pragma once

#include "raft/node.hpp"
#include "sim/linearizability.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace sim {

struct Options {
    uint64_t seed = 1;
    int nodes = 5;
    int clients = 4;
    int keys = 3;
    // Clients start operations and faults happen for runMs. Then every fault
    // is healed, crashed nodes restart, and for settleMs clients only finish
    // what they already started.
    uint64_t runMs = 20'000;
    uint64_t settleMs = 10'000;
    uint64_t tickMs = 10;
    uint64_t minDelayMs = 1;
    uint64_t maxDelayMs = 20;
    double dropRate = 0.02;
    double duplicateRate = 0.01;
    bool partitions = true;
    bool crashes = true;
    uint64_t faultEveryMs = 1000;  // mean gap between fault events
    // Chance that a node crashes right after an input changes its term, vote,
    // role or commit index, i.e. right after it acted on that change. Random
    // crashes rarely land inside the one-round-trip windows where a lost vote
    // or a premature commit would show; these do. The node restarts quickly.
    double crashAfterTransition = 0.0;
    uint64_t clientTimeoutMs = 400;
    raft::Config raft{10, 2, 64};
    // Keep the last N simulator events and print them with a failure.
    std::size_t traceEvents = 0;
};

struct Stats {
    uint64_t opsCompleted = 0;
    uint64_t opsPending = 0;
    uint64_t leadersElected = 0;
    uint64_t maxTerm = 0;
    uint64_t partitions = 0;
    uint64_t crashes = 0;
    uint64_t messagesSent = 0;
    uint64_t messagesDropped = 0;
    uint64_t entriesCommitted = 0;
    uint64_t linearizabilityStates = 0;
};

struct Result {
    bool ok = true;
    std::string failure;  // the first problem found, with context
    Stats stats;
    std::vector<Operation> history;
};

Result simulate(const Options& options);

}  // namespace sim
