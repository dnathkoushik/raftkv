// src/raft/storage.hpp
//
// What a node must not forget across a crash: its current term, its vote in
// that term, and its log (Raft paper, Figure 2, "persistent state").
//
// RaftNode keeps its own in-memory copy of the log and writes every change
// through to Storage before it emits any message that depends on the change,
// so a node can never, say, vote twice in one term after a restart. An
// implementation may buffer writes, but then whoever drives the node must
// call sync() before sending the messages from RaftNode::takeReady().

#pragma once

#include "raft/types.hpp"

#include <span>
#include <vector>

namespace raft {

struct HardState {
    Term term = 0;
    NodeId votedFor = kNoNode;

    bool operator==(const HardState&) const = default;
};

struct PersistedState {
    HardState hardState;
    std::vector<Entry> log;  // log[0] is index 1
};

class Storage {
public:
    virtual ~Storage() = default;

    virtual PersistedState load() const = 0;
    virtual void saveHardState(const HardState& hs) = 0;
    // Appends entries that start at log index `firstIndex`, which is always
    // the current last index + 1.
    virtual void append(Index firstIndex, std::span<const Entry> entries) = 0;
    // Drops every entry at index >= `fromIndex`.
    virtual void truncateFrom(Index fromIndex) = 0;
    // Makes every earlier write durable.
    virtual void sync() {}
};

// Keeps everything in memory. The simulator owns one per node and keeps it
// when it "crashes" the node, so the restarted node sees exactly what was
// written before the crash.
class MemoryStorage final : public Storage {
public:
    PersistedState load() const override { return state_; }
    void saveHardState(const HardState& hs) override { state_.hardState = hs; }
    void append(Index firstIndex, std::span<const Entry> entries) override {
        RAFT_INVARIANT(firstIndex == state_.log.size() + 1, "storage append must be contiguous");
        state_.log.insert(state_.log.end(), entries.begin(), entries.end());
    }
    void truncateFrom(Index fromIndex) override {
        RAFT_INVARIANT(fromIndex >= 1, "cannot truncate the sentinel");
        if (fromIndex <= state_.log.size()) state_.log.resize(fromIndex - 1);
    }

private:
    PersistedState state_;
};

}  // namespace raft
