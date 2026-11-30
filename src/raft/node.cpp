// src/raft/node.cpp
//
// Comments of the form "Figure 2: ..." quote the rule from the Raft paper
// (Ongaro and Ousterhout, 2014) that the code below them implements.

#include "raft/node.hpp"

#include <algorithm>

namespace raft {

const char* roleName(Role r) {
    switch (r) {
        case Role::Follower: return "follower";
        case Role::Candidate: return "candidate";
        case Role::Leader: return "leader";
    }
    return "?";
}

RaftNode::RaftNode(NodeId id, std::vector<NodeId> peers, Storage& storage, Config config, uint64_t seed)
    : id_(id), storage_(storage), config_(config), rng_(seed) {
    RAFT_INVARIANT(id != kNoNode, "node id 0 is reserved");
    RAFT_INVARIANT(config.electionTicks > config.heartbeatTicks && config.heartbeatTicks > 0,
                   "heartbeats must be more frequent than election timeouts");
    for (NodeId p : peers) {
        RAFT_INVARIANT(p != id && p != kNoNode, "bad peer id");
        peers_.push_back(Progress{p});
    }
    PersistedState s = storage_.load();
    term_ = s.hardState.term;
    votedFor_ = s.hardState.votedFor;
    log_ = std::move(s.log);
    resetElectionTimer();
}

Term RaftNode::termAt(Index i) const {
    if (i == 0) return 0;
    RAFT_INVARIANT(i <= log_.size(), "termAt past the end of the log");
    return log_[i - 1].term;
}

const Entry& RaftNode::entryAt(Index i) const {
    RAFT_INVARIANT(i >= 1 && i <= log_.size(), "entryAt out of range");
    return log_[i - 1];
}

// ---------------------------------------------------------------- inputs

void RaftNode::tick() {
    if (role_ == Role::Leader) {
        if (++heartbeatElapsed_ >= config_.heartbeatTicks) {
            heartbeatElapsed_ = 0;
            broadcastAppend();
        }
        return;
    }
    // Figure 2, Followers: "If election timeout elapses without receiving
    // AppendEntries RPC from current leader or granting vote to candidate:
    // convert to candidate." Candidates restart the election the same way.
    if (++electionElapsed_ >= electionTimeout_) {
        becomeCandidate();
        return;
    }
    // Section 5.1: "Servers retry RPCs if they do not receive a response in
    // a timely manner." A candidate asks again every heartbeat interval
    // instead of waiting for the next election when a request is lost.
    if (role_ == Role::Candidate && ++heartbeatElapsed_ >= config_.heartbeatTicks) {
        heartbeatElapsed_ = 0;
        for (Progress& p : peers_) {
            if (!p.voteGranted) send(p.peer, RequestVote{lastIndex(), lastTerm()});
        }
    }
}

void RaftNode::step(const Message& m) {
    if (m.to != id_ || progressFor(m.from) == nullptr) return;  // not for us, or not a member

    // Figure 2, All Servers: "If RPC request or response contains term T >
    // currentTerm: set currentTerm = T, convert to follower."
    if (m.term > term_) {
        const bool fromLeader = std::holds_alternative<AppendEntries>(m.payload);
        becomeFollower(m.term, fromLeader ? m.from : kNoNode);
    } else if (m.term < term_) {
        // A stale request still gets an answer carrying our term, so a
        // deposed leader or an old candidate learns it is behind. Stale
        // replies are dropped.
        if (std::holds_alternative<AppendEntries>(m.payload)) {
            send(m.from, AppendEntriesReply{false, 0, 0, 0});
        } else if (std::holds_alternative<RequestVote>(m.payload)) {
            send(m.from, RequestVoteReply{false});
        }
        return;
    }

    std::visit(
        [&](const auto& p) {
            using T = std::decay_t<decltype(p)>;
            if constexpr (std::is_same_v<T, RequestVote>) handleRequestVote(m, p);
            else if constexpr (std::is_same_v<T, RequestVoteReply>) handleRequestVoteReply(m, p);
            else if constexpr (std::is_same_v<T, AppendEntries>) handleAppendEntries(m, p);
            else handleAppendEntriesReply(m, p);
        },
        m.payload);
}

std::optional<Index> RaftNode::propose(std::string command) {
    if (role_ != Role::Leader) return std::nullopt;
    RAFT_INVARIANT(!command.empty(), "empty commands are reserved for the leader's no-op");
    std::vector<Entry> e;
    e.push_back(Entry{term_, std::move(command)});
    appendEntries(std::move(e));
    broadcastAppend();
    maybeAdvanceCommit();  // a one-node cluster commits immediately
    return lastIndex();
}

Ready RaftNode::takeReady() {
    Ready r;
    r.messages.swap(outbox_);
    for (Index i = delivered_ + 1; i <= commitIndex_; ++i) r.committed.push_back(CommittedEntry{i, log_[i - 1]});
    delivered_ = commitIndex_;
    return r;
}

// ---------------------------------------------------------------- roles

void RaftNode::becomeFollower(Term term, NodeId leader) {
    if (term > term_) setTermAndVote(term, kNoNode);
    // The election timer restarts only when we start an election, grant a
    // vote, or hear from the current leader. Seeing a higher term alone does
    // not count; otherwise a node whose log is too stale to win could keep
    // postponing everyone else's elections by timing out over and over. A
    // leader's timer was not running, so it gets a fresh one.
    if (role_ == Role::Leader) resetElectionTimer();
    role_ = Role::Follower;
    leader_ = leader;
}

void RaftNode::becomeCandidate() {
    // Figure 2, Candidates: "On conversion to candidate, start election:
    // increment currentTerm, vote for self, reset election timer, send
    // RequestVote RPCs to all other servers."
    role_ = Role::Candidate;
    leader_ = kNoNode;
    setTermAndVote(term_ + 1, id_);
    resetElectionTimer();
    heartbeatElapsed_ = 0;
    for (Progress& p : peers_) p.voteGranted = false;
    if (isQuorum(1)) {
        becomeLeader();
        return;
    }
    for (Progress& p : peers_) send(p.peer, RequestVote{lastIndex(), lastTerm()});
}

void RaftNode::becomeLeader() {
    role_ = Role::Leader;
    leader_ = id_;
    heartbeatElapsed_ = 0;
    for (Progress& p : peers_) {
        p.next = lastIndex() + 1;
        p.match = 0;
    }
    // A leader may only count replicas for entries of its own term (see
    // maybeAdvanceCommit), so entries it inherited from earlier terms stay
    // uncommitted until something from the current term commits on top of
    // them. The no-op provides that entry right away (paper, section 8).
    std::vector<Entry> noop;
    noop.push_back(Entry{term_, {}});
    appendEntries(std::move(noop));
    broadcastAppend();
    maybeAdvanceCommit();
}

// ---------------------------------------------------------------- votes

void RaftNode::handleRequestVote(const Message& m, const RequestVote& rv) {
    // Figure 2, RequestVote: "If votedFor is null or candidateId, and
    // candidate's log is at least as up-to-date as receiver's log, grant
    // vote." Section 5.4.1 defines up-to-date: compare the last terms, then
    // the lengths.
    const bool upToDate =
        rv.lastLogTerm > lastTerm() || (rv.lastLogTerm == lastTerm() && rv.lastLogIndex >= lastIndex());
    const bool free = votedFor_ == kNoNode || votedFor_ == m.from;
    const bool grant = role_ == Role::Follower && free && upToDate;
    if (grant) {
        setTermAndVote(term_, m.from);
        resetElectionTimer();
    }
    send(m.from, RequestVoteReply{grant});
}

void RaftNode::handleRequestVoteReply(const Message& m, const RequestVoteReply& r) {
    if (role_ != Role::Candidate || !r.granted) return;
    Progress* p = progressFor(m.from);
    p->voteGranted = true;
    std::size_t votes = 1;
    for (const Progress& q : peers_) votes += q.voteGranted;
    if (isQuorum(votes)) becomeLeader();
}

// ---------------------------------------------------------------- replication

void RaftNode::handleAppendEntries(const Message& m, const AppendEntries& ae) {
    // Election safety means only one leader per term, so a same-term
    // AppendEntries reaching a leader would be a bug elsewhere.
    RAFT_INVARIANT(role_ != Role::Leader, "two leaders in one term");
    // Figure 2, Candidates: "If AppendEntries RPC received from new leader:
    // convert to follower."
    if (role_ == Role::Candidate || leader_ != m.from) becomeFollower(term_, m.from);
    resetElectionTimer();

    // Figure 2, AppendEntries step 2: "Reply false if log doesn't contain an
    // entry at prevLogIndex whose term matches prevLogTerm."
    if (ae.prevLogIndex > lastIndex()) {
        send(m.from, AppendEntriesReply{false, 0, lastIndex() + 1, 0});
        return;
    }
    if (termAt(ae.prevLogIndex) != ae.prevLogTerm) {
        const Term conflict = termAt(ae.prevLogIndex);
        Index first = ae.prevLogIndex;
        while (first > 1 && termAt(first - 1) == conflict) --first;
        send(m.from, AppendEntriesReply{false, 0, first, conflict});
        return;
    }

    // Steps 3 and 4: "If an existing entry conflicts with a new one (same
    // index but different terms), delete the existing entry and all that
    // follow it. Append any new entries not already in the log." Entries
    // that already match are left alone: a delayed or duplicated message
    // must not cut off entries that a later message already appended.
    Index index = ae.prevLogIndex;
    std::size_t k = 0;
    for (; k < ae.entries.size(); ++k) {
        ++index;
        if (index > lastIndex()) break;
        if (termAt(index) != ae.entries[k].term) {
            truncateFrom(index);
            break;
        }
    }
    if (k < ae.entries.size()) {
        appendEntries(std::vector<Entry>(ae.entries.begin() + static_cast<std::ptrdiff_t>(k), ae.entries.end()));
    }

    // Step 5: "If leaderCommit > commitIndex, set commitIndex =
    // min(leaderCommit, index of last new entry)." The bound is the last
    // entry this message vouched for, not the end of our log: anything past
    // it may be a stale suffix that the leader has not checked yet.
    const Index lastVouched = ae.prevLogIndex + ae.entries.size();
    commitIndex_ = std::max(commitIndex_, std::min(ae.leaderCommit, lastVouched));
    send(m.from, AppendEntriesReply{true, lastVouched, 0, 0});
}

void RaftNode::handleAppendEntriesReply(const Message& m, const AppendEntriesReply& r) {
    if (role_ != Role::Leader) return;
    Progress& p = *progressFor(m.from);
    if (r.success) {
        // Replies can arrive out of order, so progress only moves forward.
        p.match = std::max(p.match, r.matchIndex);
        p.next = std::max(p.next, p.match + 1);
        maybeAdvanceCommit();
        if (p.next <= lastIndex()) sendAppend(p);  // keep a lagging follower catching up
        return;
    }

    Index next = r.conflictIndex;
    if (r.conflictTerm != 0) {
        // If we hold entries of the follower's conflicting term, resume right
        // after our last one; otherwise skip the whole term.
        Index i = lastIndex();
        while (i > 0 && termAt(i) > r.conflictTerm) --i;
        if (i > 0 && termAt(i) == r.conflictTerm) next = i + 1;
    }
    next = std::clamp<Index>(next, p.match + 1, lastIndex() + 1);
    if (next < p.next) {  // a stale rejection must not undo newer progress
        p.next = next;
        sendAppend(p);
    }
}

void RaftNode::sendAppend(Progress& p) {
    AppendEntries ae;
    ae.prevLogIndex = p.next - 1;
    ae.prevLogTerm = termAt(ae.prevLogIndex);
    const Index last = std::min<Index>(lastIndex(), ae.prevLogIndex + config_.maxEntriesPerMessage);
    for (Index i = p.next; i <= last; ++i) ae.entries.push_back(log_[i - 1]);
    ae.leaderCommit = commitIndex_;
    send(p.peer, std::move(ae));
}

void RaftNode::broadcastAppend() {
    for (Progress& p : peers_) sendAppend(p);
}

void RaftNode::maybeAdvanceCommit() {
    // Figure 2, Leaders: "If there exists an N such that N > commitIndex, a
    // majority of matchIndex[i] >= N, and log[N].term == currentTerm: set
    // commitIndex = N." Terms never decrease along the log, so the scan can
    // stop at the first entry from an older term.
    for (Index n = lastIndex(); n > commitIndex_ && termAt(n) == term_; --n) {
        std::size_t replicas = 1;
        for (const Progress& p : peers_) replicas += p.match >= n;
        if (isQuorum(replicas)) {
            commitIndex_ = n;
            return;
        }
    }
}

void RaftNode::send(NodeId to, Payload payload) {
    outbox_.push_back(Message{id_, to, term_, std::move(payload)});
}

// ---------------------------------------------------------------- persistence

void RaftNode::setTermAndVote(Term term, NodeId votedFor) {
    RAFT_INVARIANT(term >= term_, "term went backwards");
    term_ = term;
    votedFor_ = votedFor;
    storage_.saveHardState(HardState{term_, votedFor_});
}

void RaftNode::appendEntries(std::vector<Entry> entries) {
    storage_.append(lastIndex() + 1, entries);
    for (Entry& e : entries) log_.push_back(std::move(e));
}

void RaftNode::truncateFrom(Index i) {
    // Leader Completeness: a committed entry is in every future leader's
    // log, so no leader can ask us to drop one.
    RAFT_INVARIANT(i > commitIndex_, "truncating a committed entry");
    storage_.truncateFrom(i);
    log_.resize(i - 1);
}

// ---------------------------------------------------------------- helpers

void RaftNode::resetElectionTimer() {
    electionElapsed_ = 0;
    electionTimeout_ = static_cast<int>(
        rng_.between(static_cast<uint64_t>(config_.electionTicks), static_cast<uint64_t>(2 * config_.electionTicks - 1)));
}

RaftNode::Progress* RaftNode::progressFor(NodeId peer) {
    for (Progress& p : peers_) {
        if (p.peer == peer) return &p;
    }
    return nullptr;
}

}  // namespace raft
