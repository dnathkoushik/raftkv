// src/raft/node.hpp
//
// One Raft peer as a deterministic state machine. It does no I/O, starts no
// threads and never reads a clock. The caller feeds it three kinds of input:
//
//   tick()     one unit of logical time has passed;
//   step(m)    message m arrived from a peer;
//   propose(c) a client wants command c replicated;
//
// and after each input collects the output with takeReady(): messages to
// send and entries that became committed. Because nothing else can influence
// it, the same inputs always produce the same outputs. That is what lets the
// simulator in src/sim run thousands of randomised fault schedules and replay
// any failure exactly, and the TCP server in src/net drives the very same
// class.
//
// Implemented: leader election, log replication with the conflict-term
// back-off hint, the "only commit entries from the current term" rule, and a
// no-op entry appended by every new leader. Not implemented: snapshots and log
// compaction, membership changes, pre-vote, and leader leases.

#pragma once

#include "raft/storage.hpp"
#include "raft/types.hpp"
#include "util/rng.hpp"

#include <optional>
#include <utility>
#include <vector>

namespace raft {

enum class Role { Follower, Candidate, Leader };

const char* roleName(Role r);

struct Config {
    // A follower or candidate that hears nothing for a random number of ticks
    // in [electionTicks, 2 * electionTicks) starts an election.
    int electionTicks = 10;
    // A leader sends AppendEntries to every peer at least this often.
    int heartbeatTicks = 2;
    // Upper bound on entries carried by one AppendEntries.
    std::size_t maxEntriesPerMessage = 64;
};

struct CommittedEntry {
    Index index = 0;
    Entry entry;
};

struct Ready {
    std::vector<Message> messages;
    // Entries that became committed since the previous takeReady(), in log
    // order. After a restart the node delivers its log again from index 1
    // as it relearns the commit index; there are no snapshots.
    std::vector<CommittedEntry> committed;
};

class RaftNode {
public:
    // `peers` lists every other member of the cluster. `storage` must outlive
    // the node; whatever it already holds is loaded as the persistent state.
    RaftNode(NodeId id, std::vector<NodeId> peers, Storage& storage, Config config, uint64_t seed);

    void tick();
    void step(const Message& m);
    // Appends `command` to the log if this node is the leader and returns
    // its index. Returns nullopt otherwise; the caller should redirect the
    // client to leaderHint(). A returned index is not a promise: the entry
    // is only durable once it shows up in Ready::committed.
    std::optional<Index> propose(std::string command);
    Ready takeReady();

    NodeId id() const { return id_; }
    Role role() const { return role_; }
    Term term() const { return term_; }
    NodeId votedFor() const { return votedFor_; }
    NodeId leaderHint() const { return leader_; }
    Index commitIndex() const { return commitIndex_; }
    Index lastIndex() const { return log_.size(); }
    Term termAt(Index i) const;           // 0 for the sentinel index 0
    const Entry& entryAt(Index i) const;  // 1 <= i <= lastIndex()
    std::size_t clusterSize() const { return peers_.size() + 1; }

private:
    struct Progress {
        NodeId peer = kNoNode;
        Index next = 1;   // next log index to send to this peer
        Index match = 0;  // highest index known to be replicated on it
        bool voteGranted = false;
    };

    void becomeFollower(Term term, NodeId leader);
    void becomeCandidate();
    void becomeLeader();

    void handleRequestVote(const Message& m, const RequestVote& rv);
    void handleRequestVoteReply(const Message& m, const RequestVoteReply& r);
    void handleAppendEntries(const Message& m, const AppendEntries& ae);
    void handleAppendEntriesReply(const Message& m, const AppendEntriesReply& r);

    void sendAppend(Progress& p);
    void broadcastAppend();
    void maybeAdvanceCommit();
    void send(NodeId to, Payload payload);

    void setTermAndVote(Term term, NodeId votedFor);
    void appendEntries(std::vector<Entry> entries);
    void truncateFrom(Index i);

    void resetElectionTimer();
    Progress* progressFor(NodeId peer);
    bool isQuorum(std::size_t votes) const { return votes * 2 > clusterSize(); }
    Term lastTerm() const { return termAt(lastIndex()); }

    const NodeId id_;
    std::vector<Progress> peers_;
    Storage& storage_;
    const Config config_;
    util::Rng rng_;

    // Persistent (mirrored in storage_).
    Term term_ = 0;
    NodeId votedFor_ = kNoNode;
    std::vector<Entry> log_;  // log_[0] is index 1

    // Volatile.
    Role role_ = Role::Follower;
    NodeId leader_ = kNoNode;
    Index commitIndex_ = 0;
    Index delivered_ = 0;  // highest index handed out in Ready::committed
    int electionElapsed_ = 0;
    int electionTimeout_ = 0;
    int heartbeatElapsed_ = 0;

    std::vector<Message> outbox_;
};

}  // namespace raft
