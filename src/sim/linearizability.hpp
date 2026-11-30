// src/sim/linearizability.hpp
//
// Decides whether a history of client operations is linearizable: whether
// every operation can be given a single instant, between the moment it was
// invoked and the moment it returned, such that executing them one at a time
// in that order explains every result a client saw.
//
// The search is Wing and Gong's algorithm with the state cache Lowe added
// (also what Porcupine uses): repeatedly pick an operation that may go next,
// apply it to a model of the map, and backtrack when some returned operation
// can no longer be placed. Operations on different keys never constrain each
// other, so each key is checked separately, which keeps the search small.
//
// An operation that never returned (the client gave up, or the run ended)
// may or may not have taken effect. A pending put or append may be placed
// anywhere after its invocation, or nowhere. A pending get observed nothing
// and is ignored.

#pragma once

#include "kv/command.hpp"

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace sim {

inline constexpr uint64_t kPending = std::numeric_limits<uint64_t>::max();

struct Operation {
    int client = 0;
    kv::OpType type = kv::OpType::Get;
    std::string key;
    std::string input;   // the value written by put or append
    std::string output;  // the value a get returned
    uint64_t invoke = 0;
    uint64_t complete = kPending;  // kPending if it never returned
};

struct LinearizabilityResult {
    bool ok = true;
    // On failure: the key whose history has no valid order, and a printout
    // of that history.
    std::string key;
    std::string detail;
    std::size_t operations = 0;      // operations checked (pending gets excluded)
    std::size_t statesExplored = 0;  // search nodes visited, summed over keys
    bool gaveUp = false;             // a key hit maxStatesPerKey; ok stays true
};

LinearizabilityResult checkLinearizable(const std::vector<Operation>& history,
                                        std::size_t maxStatesPerKey = 10'000'000);

std::string describe(const Operation& op);

}  // namespace sim
