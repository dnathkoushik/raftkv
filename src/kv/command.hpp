// src/kv/command.hpp
//
// The commands clients send and the replicated log stores. Every command
// carries the client's id and a per-client sequence number. Clients issue one
// command at a time and retry it with the same (clientId, seq) until they get
// an answer, which is what lets the state machine apply each command exactly
// once even when a retry ends up in the log twice.

#pragma once

#include "raft/types.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace kv {

enum class OpType : uint8_t { Get = 1, Put = 2, Append = 3 };

const char* opName(OpType t);

struct Command {
    OpType type = OpType::Get;
    uint64_t clientId = 0;
    uint64_t seq = 0;
    std::string key;
    std::string value;  // ignored for Get

    bool operator==(const Command&) const = default;
};

std::string encode(const Command& c);
std::optional<Command> decodeCommand(std::string_view bytes);

enum class Status : uint8_t { Ok = 0, NotLeader = 1 };

struct ClientRequest {
    Command command;
};

struct ClientReply {
    uint64_t clientId = 0;
    uint64_t seq = 0;
    Status status = Status::Ok;
    // Ok: for Get, the value read ("" if the key is absent); empty otherwise.
    std::string value;
    // NotLeader: the leader this node last heard from, or raft::kNoNode.
    raft::NodeId leaderHint = raft::kNoNode;
};

}  // namespace kv
