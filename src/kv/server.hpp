// src/kv/server.hpp
//
// One replica of the key-value service: a RaftNode, the StateMachine it
// feeds, and the bookkeeping that matches applied commands back to waiting
// clients. Like RaftNode it does no I/O. The simulator and the TCP server
// both drive it the same way: call tick(), step() or handleRequest(), then
// poll() and deliver what comes out.
//
// Every command goes through the log, reads included. A leader that answered
// a Get from its local map could be a deposed leader that has not heard of
// its successor yet, and would return a stale value.

#pragma once

#include "kv/command.hpp"
#include "kv/state_machine.hpp"
#include "raft/node.hpp"

#include <set>
#include <utility>
#include <vector>

namespace kv {

class Server {
public:
    Server(raft::NodeId id, std::vector<raft::NodeId> peers, raft::Storage& storage, raft::Config config,
           uint64_t seed);

    void tick() { raft_.tick(); }
    void step(const raft::Message& m) { raft_.step(m); }
    void handleRequest(const ClientRequest& r);

    struct Output {
        std::vector<raft::Message> messages;
        std::vector<ClientReply> replies;
        // Entries applied by this poll, for whoever wants to audit them.
        std::vector<raft::CommittedEntry> applied;
    };
    Output poll();

    const raft::RaftNode& raft() const { return raft_; }
    const StateMachine& stateMachine() const { return sm_; }
    raft::Index appliedIndex() const { return applied_; }

private:
    raft::RaftNode raft_;
    StateMachine sm_;
    raft::Index applied_ = 0;
    // Requests this node appended and has not answered yet, keyed by
    // (clientId, seq).
    std::set<std::pair<uint64_t, uint64_t>> waiting_;
    std::vector<ClientReply> replies_;
};

}  // namespace kv
