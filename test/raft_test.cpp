// test/raft_test.cpp
//
// Rule-by-rule tests of RaftNode. A tiny in-test "network" delivers messages
// synchronously and can cut links, so each test sets up exactly the
// situation one rule is about. The randomised end-to-end checks live in
// simulation_test.cpp.

#include "raft/node.hpp"

#include <gtest/gtest.h>

#include <deque>
#include <map>
#include <memory>
#include <set>

using namespace raft;

namespace {

Config testConfig() { return Config{10, 2, 64}; }

struct Net {
    explicit Net(int n, Config cfg = testConfig()) : config(cfg) {
        storages.resize(n);
        for (int i = 0; i < n; ++i) storages[i] = std::make_unique<MemoryStorage>();
        for (int i = 0; i < n; ++i) restart(static_cast<NodeId>(i + 1));
    }

    RaftNode& node(NodeId id) { return *nodes[id - 1]; }
    MemoryStorage& storage(NodeId id) { return *storages[id - 1]; }
    int size() const { return static_cast<int>(nodes.size()); }

    // Rebuilds node `id` from its storage, as a crash and restart would.
    void restart(NodeId id) {
        if (nodes.size() < storages.size()) nodes.resize(storages.size());
        std::vector<NodeId> peers;
        for (int i = 1; i <= static_cast<int>(storages.size()); ++i) {
            if (static_cast<NodeId>(i) != id) peers.push_back(static_cast<NodeId>(i));
        }
        nodes[id - 1] = std::make_unique<RaftNode>(id, peers, *storages[id - 1], config, 1000 + id);
        delivered[id].clear();
    }

    bool linked(NodeId a, NodeId b) const { return !cut.contains({a, b}) && !cut.contains({b, a}); }
    void isolate(NodeId id) {
        for (int i = 1; i <= size(); ++i) cut.insert({id, static_cast<NodeId>(i)});
    }
    void heal() { cut.clear(); }

    // Collects output from every node and delivers messages until none are
    // left in flight.
    void pump() {
        for (int round = 0; round < 10000; ++round) {
            for (int i = 1; i <= size(); ++i) collect(static_cast<NodeId>(i));
            if (queue.empty()) return;
            Message m = std::move(queue.front());
            queue.pop_front();
            if (linked(m.from, m.to)) node(m.to).step(m);
        }
        FAIL() << "messages never settled";
    }

    void collect(NodeId id) {
        Ready r = node(id).takeReady();
        for (Message& m : r.messages) queue.push_back(std::move(m));
        for (CommittedEntry& c : r.committed) delivered[id].push_back(c);
    }

    void tickAll(int ticks) {
        for (int t = 0; t < ticks; ++t) {
            for (int i = 1; i <= size(); ++i) node(static_cast<NodeId>(i)).tick();
            pump();
        }
    }

    // Times out `id` and lets the election run with everyone reachable.
    void elect(NodeId id) {
        for (int t = 0; t < 2 * config.electionTicks && node(id).role() != Role::Candidate; ++t) node(id).tick();
        pump();
        ASSERT_EQ(node(id).role(), Role::Leader);
    }

    std::vector<NodeId> leaders() {
        std::vector<NodeId> out;
        for (int i = 1; i <= size(); ++i) {
            if (node(static_cast<NodeId>(i)).role() == Role::Leader) out.push_back(static_cast<NodeId>(i));
        }
        return out;
    }

    Config config;
    std::vector<std::unique_ptr<MemoryStorage>> storages;
    std::vector<std::unique_ptr<RaftNode>> nodes;
    std::deque<Message> queue;
    std::set<std::pair<NodeId, NodeId>> cut;
    std::map<NodeId, std::vector<CommittedEntry>> delivered;
};

Message msg(NodeId from, NodeId to, Term term, Payload p) { return Message{from, to, term, std::move(p)}; }

template <class T>
std::vector<T> payloadsOf(const std::vector<Message>& ms) {
    std::vector<T> out;
    for (const Message& m : ms) {
        if (const T* p = std::get_if<T>(&m.payload)) out.push_back(*p);
    }
    return out;
}

// A node whose storage already holds `log` at `term`, with no vote cast.
std::unique_ptr<RaftNode> nodeWithLog(MemoryStorage& s, NodeId id, std::vector<NodeId> peers, Term term,
                                      std::vector<Entry> log) {
    s.saveHardState(HardState{term, kNoNode});
    s.append(1, log);
    return std::make_unique<RaftNode>(id, std::move(peers), s, testConfig(), 7);
}

}  // namespace

// ------------------------------------------------------------------ election

TEST(Election, SingleNodeElectsItselfAndCommitsAtOnce) {
    Net net(1);
    net.tickAll(20);
    ASSERT_EQ(net.node(1).role(), Role::Leader);
    ASSERT_TRUE(net.node(1).propose("x").has_value());
    net.pump();
    ASSERT_EQ(net.delivered[1].size(), 2u);  // the leader's no-op, then "x"
    EXPECT_EQ(net.delivered[1][0].entry.data, "");
    EXPECT_EQ(net.delivered[1][1].entry.data, "x");
}

TEST(Election, ThreeNodesAgreeOnOneLeader) {
    Net net(3);
    net.tickAll(40);
    const std::vector<NodeId> leaders = net.leaders();
    ASSERT_EQ(leaders.size(), 1u);
    const Term t = net.node(leaders[0]).term();
    for (int i = 1; i <= 3; ++i) {
        EXPECT_EQ(net.node(static_cast<NodeId>(i)).term(), t);
        EXPECT_EQ(net.node(static_cast<NodeId>(i)).leaderHint(), leaders[0]);
    }
}

TEST(Election, CandidateStartsElectionWithNewTermAndSelfVote) {
    MemoryStorage s;
    RaftNode n(1, {2, 3}, s, testConfig(), 1);
    for (int t = 0; t < 20 && n.role() != Role::Candidate; ++t) n.tick();
    ASSERT_EQ(n.role(), Role::Candidate);
    EXPECT_EQ(n.term(), 1u);
    EXPECT_EQ(n.votedFor(), 1u);
    EXPECT_EQ(s.load().hardState, (HardState{1, 1}));  // persisted before asking anyone
    EXPECT_EQ(payloadsOf<RequestVote>(n.takeReady().messages).size(), 2u);
}

TEST(Election, CandidateRetriesVoteRequestsThatGotNoAnswer) {
    MemoryStorage s;
    RaftNode n(1, {2, 3, 4, 5}, s, testConfig(), 1);
    for (int t = 0; t < 20 && n.role() != Role::Candidate; ++t) n.tick();
    ASSERT_EQ(n.role(), Role::Candidate);
    n.takeReady();  // every request is lost
    n.step(msg(2, 1, n.term(), RequestVoteReply{true}));
    for (int t = 0; t < testConfig().heartbeatTicks; ++t) n.tick();
    std::set<NodeId> asked;
    for (const Message& m : n.takeReady().messages) {
        if (std::holds_alternative<RequestVote>(m.payload)) asked.insert(m.to);
    }
    EXPECT_EQ(asked, (std::set<NodeId>{3, 4, 5}));  // not node 2, which already voted
    EXPECT_EQ(n.role(), Role::Candidate);
}

TEST(Election, ElectionTimeoutIsRandomisedWithinRange) {
    std::set<int> timeouts;
    for (uint64_t seed = 0; seed < 50; ++seed) {
        MemoryStorage s;
        RaftNode n(1, {2, 3}, s, testConfig(), seed);
        int ticks = 0;
        while (n.role() != Role::Candidate) {
            n.tick();
            ++ticks;
        }
        EXPECT_GE(ticks, 10);
        EXPECT_LT(ticks, 20);
        timeouts.insert(ticks);
    }
    EXPECT_GT(timeouts.size(), 3u);
}

TEST(Election, RejectsCandidateWithOlderLastTerm) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 1, {2, 3}, 3, {{1, "a"}, {3, "b"}});
    // Longer log, but its last term (2) is older than ours (3).
    n->step(msg(2, 1, 4, RequestVote{5, 2}));
    auto votes = payloadsOf<RequestVoteReply>(n->takeReady().messages);
    ASSERT_EQ(votes.size(), 1u);
    EXPECT_FALSE(votes[0].granted);
    EXPECT_EQ(n->term(), 4u);  // the higher term is still adopted
    EXPECT_EQ(n->votedFor(), kNoNode);
}

TEST(Election, RejectsCandidateWithShorterLogInSameLastTerm) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 1, {2, 3}, 2, {{1, "a"}, {2, "b"}, {2, "c"}});
    n->step(msg(2, 1, 3, RequestVote{2, 2}));
    EXPECT_FALSE(payloadsOf<RequestVoteReply>(n->takeReady().messages).at(0).granted);
    n->step(msg(3, 1, 3, RequestVote{3, 2}));
    EXPECT_TRUE(payloadsOf<RequestVoteReply>(n->takeReady().messages).at(0).granted);
}

TEST(Election, VotesOncePerTermEvenAcrossRestart) {
    MemoryStorage s;
    {
        RaftNode n(1, {2, 3}, s, testConfig(), 1);
        n.step(msg(2, 1, 5, RequestVote{0, 0}));
        EXPECT_TRUE(payloadsOf<RequestVoteReply>(n.takeReady().messages).at(0).granted);
    }
    RaftNode restarted(1, {2, 3}, s, testConfig(), 2);
    EXPECT_EQ(restarted.term(), 5u);
    EXPECT_EQ(restarted.votedFor(), 2u);
    restarted.step(msg(3, 1, 5, RequestVote{0, 0}));
    EXPECT_FALSE(payloadsOf<RequestVoteReply>(restarted.takeReady().messages).at(0).granted);
    // Asking again for the vote it already has is fine (duplicated message).
    restarted.step(msg(2, 1, 5, RequestVote{0, 0}));
    EXPECT_TRUE(payloadsOf<RequestVoteReply>(restarted.takeReady().messages).at(0).granted);
}

TEST(Election, LeaderStepsDownOnHigherTerm) {
    Net net(3);
    net.elect(1);
    const Term t = net.node(1).term();
    net.node(1).step(msg(2, 1, t + 1, AppendEntriesReply{false, 0, 0, 0}));
    EXPECT_EQ(net.node(1).role(), Role::Follower);
    EXPECT_EQ(net.node(1).term(), t + 1);
    EXPECT_FALSE(net.node(1).propose("x").has_value());
}

TEST(Election, StaleLeaderIsToldTheNewTerm) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 1, {2, 3}, 7, {});
    n->step(msg(2, 1, 6, AppendEntries{0, 0, {{6, "late"}}, 0}));
    Ready r = n->takeReady();
    ASSERT_EQ(r.messages.size(), 1u);
    EXPECT_EQ(r.messages[0].term, 7u);
    EXPECT_FALSE(std::get<AppendEntriesReply>(r.messages[0].payload).success);
    EXPECT_EQ(n->lastIndex(), 0u);
}

TEST(Election, MinorityCannotElectALeader) {
    Net net(5);
    net.isolate(1);
    net.isolate(2);
    for (int t = 0; t < 200; ++t) {
        net.node(1).tick();
        net.node(2).tick();
        net.pump();
    }
    EXPECT_TRUE(net.leaders().empty());
}

// --------------------------------------------------------------- replication

TEST(Replication, CommittedEntriesReachEveryNodeInOrder) {
    Net net(3);
    net.elect(1);
    for (int i = 0; i < 100; ++i) ASSERT_TRUE(net.node(1).propose("cmd" + std::to_string(i)).has_value());
    net.tickAll(4);  // a heartbeat carries the final commit index to followers
    for (NodeId id = 1; id <= 3; ++id) {
        const auto& d = net.delivered[id];
        ASSERT_EQ(d.size(), 101u) << "node " << id;
        for (std::size_t i = 0; i < d.size(); ++i) EXPECT_EQ(d[i].index, i + 1);
        EXPECT_EQ(d[1].entry.data, "cmd0");
        EXPECT_EQ(d[100].entry.data, "cmd99");
    }
}

TEST(Replication, LeaderNeedsAMajorityToCommit) {
    Net net(3);
    net.elect(1);
    const Index base = net.node(1).commitIndex();
    net.isolate(2);
    net.isolate(3);
    net.node(1).propose("x");
    net.tickAll(10);
    EXPECT_EQ(net.node(1).commitIndex(), base);
    net.heal();
    net.tickAll(4);
    EXPECT_EQ(net.node(1).commitIndex(), base + 1);
}

TEST(Replication, FollowerTruncatesConflictingSuffix) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 2, {1, 3}, 2, {{1, "a"}, {2, "stale1"}, {2, "stale2"}});
    n->step(msg(1, 2, 3, AppendEntries{1, 1, {{3, "new"}}, 0}));
    ASSERT_EQ(n->lastIndex(), 2u);
    EXPECT_EQ(n->entryAt(2), (Entry{3, "new"}));
    EXPECT_EQ(s.load().log.size(), 2u);  // the truncation reached storage too
    auto reply = payloadsOf<AppendEntriesReply>(n->takeReady().messages).at(0);
    EXPECT_TRUE(reply.success);
    EXPECT_EQ(reply.matchIndex, 2u);
}

TEST(Replication, DelayedAppendDoesNotTruncateNewerEntries) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 2, {1, 3}, 1, {});
    n->step(msg(1, 2, 1, AppendEntries{0, 0, {{1, "a"}, {1, "b"}, {1, "c"}}, 0}));
    // An older message carrying only a prefix shows up late.
    n->step(msg(1, 2, 1, AppendEntries{0, 0, {{1, "a"}}, 0}));
    EXPECT_EQ(n->lastIndex(), 3u);
    auto replies = payloadsOf<AppendEntriesReply>(n->takeReady().messages);
    ASSERT_EQ(replies.size(), 2u);
    EXPECT_EQ(replies[1].matchIndex, 1u);  // it only vouches for what it carried
}

TEST(Replication, RejectionHintWhenFollowerLogIsShort) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 2, {1, 3}, 1, {{1, "a"}});
    n->step(msg(1, 2, 1, AppendEntries{5, 1, {}, 0}));
    auto r = payloadsOf<AppendEntriesReply>(n->takeReady().messages).at(0);
    EXPECT_FALSE(r.success);
    EXPECT_EQ(r.conflictTerm, 0u);
    EXPECT_EQ(r.conflictIndex, 2u);
}

TEST(Replication, RejectionHintPointsAtFirstEntryOfConflictingTerm) {
    MemoryStorage s;
    auto n = nodeWithLog(s, 2, {1, 3}, 4, {{1, "a"}, {2, "b"}, {2, "c"}, {2, "d"}});
    n->step(msg(1, 2, 4, AppendEntries{4, 3, {}, 0}));
    auto r = payloadsOf<AppendEntriesReply>(n->takeReady().messages).at(0);
    EXPECT_FALSE(r.success);
    EXPECT_EQ(r.conflictTerm, 2u);
    EXPECT_EQ(r.conflictIndex, 2u);
}

TEST(Replication, LaggingFollowerCatchesUpInFewRoundTrips) {
    // The leader's log has 3 entries of term 1 and 3 of term 3; the follower
    // has the same first entry and then 4 entries of term 2 that never
    // committed. One hint should skip the whole term-2 run.
    MemoryStorage ls, fs;
    auto leader = nodeWithLog(ls, 1, {2}, 3, {{1, "a"}, {1, "b"}, {1, "c"}, {3, "d"}, {3, "e"}, {3, "f"}});
    auto follower = nodeWithLog(fs, 2, {1}, 3, {{1, "a"}, {2, "x"}, {2, "y"}, {2, "z"}, {2, "w"}});
    for (int t = 0; t < 40 && leader->role() != Role::Leader; ++t) {
        leader->tick();
        for (Message& m : leader->takeReady().messages) follower->step(m);
        for (Message& m : follower->takeReady().messages) leader->step(m);
    }
    ASSERT_EQ(leader->role(), Role::Leader);
    int roundTrips = 0;
    for (; roundTrips < 10 && follower->lastIndex() != leader->lastIndex(); ++roundTrips) {
        leader->tick();
        for (Message& m : leader->takeReady().messages) follower->step(m);
        for (Message& m : follower->takeReady().messages) leader->step(m);
    }
    ASSERT_EQ(follower->lastIndex(), leader->lastIndex());
    for (Index i = 1; i <= leader->lastIndex(); ++i) EXPECT_EQ(follower->entryAt(i), leader->entryAt(i));
    EXPECT_LE(roundTrips, 3);
}

TEST(Replication, CommitIndexIsBoundedByEntriesTheMessageVouchedFor) {
    // The follower holds a stale index 3 from term 1. The leader of term 2
    // has committed index 3 (its own entry), but this message only covers
    // index 1, so the follower must not mark its stale index 3 committed.
    MemoryStorage s;
    auto n = nodeWithLog(s, 2, {1, 3}, 2, {{1, "a"}, {1, "stale"}, {1, "stale"}});
    n->step(msg(1, 2, 2, AppendEntries{0, 0, {{1, "a"}}, 3}));
    EXPECT_EQ(n->commitIndex(), 1u);
}

TEST(Replication, LeaderOnlyCountsReplicasForItsOwnTerm) {
    // Raft paper, Figure 8: an entry from an older term is not committed just
    // because a majority stores it. Node 1 becomes leader of term 3 with an
    // entry from term 2 that it has not committed.
    MemoryStorage s;
    auto n = nodeWithLog(s, 1, {2, 3, 4, 5}, 2, {{1, "a"}, {2, "b"}});
    for (int t = 0; t < 40 && n->role() != Role::Candidate; ++t) n->tick();
    n->takeReady();
    const Term term = n->term();
    for (NodeId v : {2u, 3u}) n->step(msg(v, 1, term, RequestVoteReply{true}));
    ASSERT_EQ(n->role(), Role::Leader);
    ASSERT_EQ(n->lastIndex(), 3u);  // the no-op of the new term
    n->takeReady();

    // A majority acknowledges index 2 (the old-term entry) but not the no-op.
    for (NodeId f : {2u, 3u}) n->step(msg(f, 1, term, AppendEntriesReply{true, 2, 0, 0}));
    EXPECT_EQ(n->commitIndex(), 0u);
    // Once the no-op is on a majority, everything up to it commits together.
    for (NodeId f : {2u, 3u}) n->step(msg(f, 1, term, AppendEntriesReply{true, 3, 0, 0}));
    EXPECT_EQ(n->commitIndex(), 3u);
}

TEST(Replication, RestartedNodeRedeliversItsLogOnceCommitIsRelearned) {
    Net net(3);
    net.elect(1);
    net.node(1).propose("x");
    net.node(1).propose("y");
    net.tickAll(4);
    ASSERT_EQ(net.delivered[2].size(), 3u);
    net.restart(2);
    EXPECT_EQ(net.node(2).commitIndex(), 0u);
    EXPECT_EQ(net.node(2).lastIndex(), 3u);
    net.tickAll(4);
    ASSERT_EQ(net.delivered[2].size(), 3u);
    EXPECT_EQ(net.delivered[2][2].entry.data, "y");
}

TEST(Replication, NewLeaderKeepsEveryCommittedEntry) {
    Net net(5);
    net.elect(1);
    for (int i = 0; i < 10; ++i) net.node(1).propose("v" + std::to_string(i));
    net.tickAll(4);
    const Index committed = net.node(1).commitIndex();
    ASSERT_EQ(committed, 11u);
    net.isolate(1);
    net.tickAll(60);
    net.heal();
    net.tickAll(20);
    const std::vector<NodeId> leaders = net.leaders();
    ASSERT_EQ(leaders.size(), 1u);
    EXPECT_NE(leaders[0], 1u);
    for (Index i = 1; i <= committed; ++i) {
        EXPECT_EQ(net.node(leaders[0]).entryAt(i), net.node(1).entryAt(i));
    }
}

TEST(Replication, ProposalsOnAFollowerAreRefused) {
    Net net(3);
    net.elect(1);
    EXPECT_FALSE(net.node(2).propose("x").has_value());
    EXPECT_EQ(net.node(2).leaderHint(), 1u);
}
