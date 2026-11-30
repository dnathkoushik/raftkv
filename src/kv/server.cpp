// src/kv/server.cpp

#include "kv/server.hpp"

namespace kv {

Server::Server(raft::NodeId id, std::vector<raft::NodeId> peers, raft::Storage& storage, raft::Config config,
               uint64_t seed)
    : raft_(id, std::move(peers), storage, config, seed) {}

void Server::handleRequest(const ClientRequest& r) {
    const Command& c = r.command;
    if (raft_.role() != raft::Role::Leader) {
        replies_.push_back(ClientReply{c.clientId, c.seq, Status::NotLeader, {}, raft_.leaderHint()});
        return;
    }
    // A retry of the command this client last had applied: answer from the
    // session table. That command is committed, so its result is final.
    if (auto cached = sm_.cachedResult(c.clientId, c.seq)) {
        replies_.push_back(ClientReply{c.clientId, c.seq, Status::Ok, *cached, raft::kNoNode});
        return;
    }
    // Older than what is already applied: the client has moved on.
    if (c.seq < sm_.lastSeq(c.clientId)) return;
    // The command may already be in the log from an earlier attempt; append
    // it again anyway. If that earlier entry was overwritten by a later
    // leader, this copy is the only one, and if it was not, the state
    // machine drops the duplicate.
    raft_.propose(encode(c));
    waiting_.insert({c.clientId, c.seq});
}

Server::Output Server::poll() {
    raft::Ready ready = raft_.takeReady();
    Output out;
    out.messages = std::move(ready.messages);
    for (raft::CommittedEntry& ce : ready.committed) {
        RAFT_INVARIANT(ce.index == applied_ + 1, "entries must be applied in order");
        applied_ = ce.index;
        if (!ce.entry.data.empty()) {
            std::optional<Command> c = decodeCommand(ce.entry.data);
            RAFT_INVARIANT(c.has_value(), "committed entry does not decode");
            ApplyResult result = sm_.apply(*c);
            // Answer whoever is waiting for this command here, and drop
            // waiters for older commands of the same client: it has moved on.
            auto first = waiting_.lower_bound({c->clientId, 0});
            auto last = waiting_.upper_bound({c->clientId, c->seq});
            for (auto it = first; it != last; ++it) {
                if (it->second == c->seq) {
                    replies_.push_back(ClientReply{c->clientId, c->seq, Status::Ok, result.value, raft::kNoNode});
                }
            }
            waiting_.erase(first, last);
        }
        out.applied.push_back(std::move(ce));
    }
    out.replies.swap(replies_);
    return out;
}

}  // namespace kv
