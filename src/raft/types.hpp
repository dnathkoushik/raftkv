// src/raft/types.hpp
//
// Vocabulary shared by the Raft core, the simulator and the network layer.
// Log indices start at 1; index 0 is a sentinel whose term is 0, so every
// node's log "contains" it and prevLogIndex = 0 always matches.

#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

namespace raft {

using NodeId = uint32_t;
using Term = uint64_t;
using Index = uint64_t;

// Node ids start at 1, so 0 can mean "nobody" (no vote, no known leader).
inline constexpr NodeId kNoNode = 0;

struct Entry {
    Term term = 0;
    // Opaque command bytes. An empty command is the no-op a new leader
    // appends so it can commit entries left over from earlier terms.
    std::string data;

    bool operator==(const Entry&) const = default;
};

struct RequestVote {
    Index lastLogIndex = 0;
    Term lastLogTerm = 0;
};

struct RequestVoteReply {
    bool granted = false;
};

struct AppendEntries {
    Index prevLogIndex = 0;
    Term prevLogTerm = 0;
    std::vector<Entry> entries;
    Index leaderCommit = 0;
};

struct AppendEntriesReply {
    bool success = false;
    // On success: the last index this request proved the follower holds.
    Index matchIndex = 0;
    // On failure, a hint so the leader can skip a whole term at a time
    // instead of probing one index per round trip (Raft paper, section 5.3):
    //   conflictTerm == 0: the follower's log ends before prevLogIndex and
    //                      conflictIndex is its lastIndex + 1;
    //   otherwise:         the follower has conflictTerm at prevLogIndex and
    //                      conflictIndex is its first entry of that term.
    Index conflictIndex = 0;
    Term conflictTerm = 0;
};

using Payload = std::variant<RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply>;

struct Message {
    NodeId from = kNoNode;
    NodeId to = kNoNode;
    Term term = 0;
    Payload payload;
};

// Thrown when the core detects that one of Raft's safety properties would be
// broken (for example, truncating a committed entry). It means a bug, never a
// network condition; the simulator reports it as a failure.
struct InvariantViolation : std::logic_error {
    using std::logic_error::logic_error;
};

}  // namespace raft

#define RAFT_INVARIANT(cond, what)                                                      \
    do {                                                                                \
        if (!(cond)) throw ::raft::InvariantViolation(std::string(what) + " [" #cond "]"); \
    } while (0)
