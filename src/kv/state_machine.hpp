// src/kv/state_machine.hpp
//
// The replicated map. Every node applies the same committed commands in the
// same order, so every node's StateMachine goes through the same states.

#pragma once

#include "kv/command.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace kv {

struct ApplyResult {
    // The command was already applied: a retry reached the log twice.
    bool duplicate = false;
    // The value a Get read; empty for Put and Append.
    std::string value;
};

class StateMachine {
public:
    ApplyResult apply(const Command& c);

    // The result of the client's latest applied command, if that command is
    // `seq`. Lets a leader answer a retry without appending it again.
    std::optional<std::string> cachedResult(uint64_t clientId, uint64_t seq) const;
    // Highest seq applied for this client, 0 if none.
    uint64_t lastSeq(uint64_t clientId) const;

    std::optional<std::string> get(const std::string& key) const;
    std::size_t size() const { return data_.size(); }
    // Order-independent of how the state was reached: equal maps and session
    // tables give equal digests.
    uint64_t digest() const;

private:
    struct Session {
        uint64_t seq = 0;
        std::string result;
    };

    // Ordered maps keep digest() and iteration deterministic.
    std::map<std::string, std::string> data_;
    std::map<uint64_t, Session> sessions_;
};

}  // namespace kv
