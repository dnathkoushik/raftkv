// test/kv_test.cpp
//
// The command codec, the state machine's exactly-once rule, and the server's
// request handling on a single node (a one-node cluster commits at once).

#include "kv/server.hpp"

#include <gtest/gtest.h>

using namespace kv;

namespace {

Command cmd(OpType t, uint64_t client, uint64_t seq, std::string key, std::string value = {}) {
    return Command{t, client, seq, std::move(key), std::move(value)};
}

}  // namespace

TEST(Codec, CommandRoundTrips) {
    const Command c = cmd(OpType::Append, 42, 7, "key with spaces", std::string("bin\0ary", 7));
    EXPECT_EQ(decodeCommand(encode(c)), c);
}

TEST(Codec, RejectsTruncatedTrailingAndUnknownInput) {
    const std::string bytes = encode(cmd(OpType::Put, 1, 1, "k", "v"));
    for (std::size_t n = 0; n < bytes.size(); ++n) EXPECT_FALSE(decodeCommand(bytes.substr(0, n))) << n;
    EXPECT_FALSE(decodeCommand(bytes + "x"));
    std::string badType = bytes;
    badType[0] = 9;
    EXPECT_FALSE(decodeCommand(badType));
}

TEST(StateMachine, PutAppendGet) {
    StateMachine sm;
    EXPECT_EQ(sm.apply(cmd(OpType::Get, 1, 1, "k")).value, "");
    sm.apply(cmd(OpType::Put, 1, 2, "k", "a"));
    sm.apply(cmd(OpType::Append, 1, 3, "k", "b"));
    sm.apply(cmd(OpType::Append, 1, 4, "new", "x"));
    EXPECT_EQ(sm.apply(cmd(OpType::Get, 1, 5, "k")).value, "ab");
    EXPECT_EQ(sm.get("new"), "x");
    EXPECT_FALSE(sm.get("missing").has_value());
}

TEST(StateMachine, AppliesEachClientCommandOnce) {
    StateMachine sm;
    sm.apply(cmd(OpType::Append, 1, 1, "k", "a"));
    const ApplyResult again = sm.apply(cmd(OpType::Append, 1, 1, "k", "a"));
    EXPECT_TRUE(again.duplicate);
    EXPECT_EQ(sm.get("k"), "a");
    // Other clients have their own sequence numbers.
    sm.apply(cmd(OpType::Append, 2, 1, "k", "b"));
    EXPECT_EQ(sm.get("k"), "ab");
    // An older command than the latest one is dropped too.
    sm.apply(cmd(OpType::Append, 1, 2, "k", "c"));
    EXPECT_TRUE(sm.apply(cmd(OpType::Append, 1, 1, "k", "a")).duplicate);
    EXPECT_EQ(sm.get("k"), "abc");
}

TEST(StateMachine, DuplicateGetReturnsTheOriginalRead) {
    StateMachine sm;
    sm.apply(cmd(OpType::Put, 1, 1, "k", "old"));
    sm.apply(cmd(OpType::Get, 2, 1, "k"));
    sm.apply(cmd(OpType::Put, 1, 2, "k", "new"));
    const ApplyResult retry = sm.apply(cmd(OpType::Get, 2, 1, "k"));
    EXPECT_TRUE(retry.duplicate);
    EXPECT_EQ(retry.value, "old");
    EXPECT_EQ(sm.cachedResult(2, 1), "old");
    EXPECT_FALSE(sm.cachedResult(2, 2).has_value());
}

TEST(StateMachine, DigestDependsOnStateOnly) {
    StateMachine a, b;
    a.apply(cmd(OpType::Put, 1, 1, "x", "1"));
    a.apply(cmd(OpType::Put, 2, 1, "y", "2"));
    b.apply(cmd(OpType::Put, 2, 1, "y", "2"));
    b.apply(cmd(OpType::Put, 1, 1, "x", "1"));
    EXPECT_EQ(a.digest(), b.digest());
    b.apply(cmd(OpType::Get, 3, 1, "x"));
    EXPECT_NE(a.digest(), b.digest());
}

namespace {

struct SingleNode {
    SingleNode() : server(1, {}, storage, raft::Config{10, 2, 64}, 1) {
        for (int t = 0; t < 20 && server.raft().role() != raft::Role::Leader; ++t) server.tick();
        server.poll();
    }
    std::vector<ClientReply> request(const Command& c) {
        server.handleRequest(ClientRequest{c});
        return server.poll().replies;
    }
    raft::MemoryStorage storage;
    Server server;
};

}  // namespace

TEST(Server, AnswersOnceTheCommandIsApplied) {
    SingleNode n;
    ASSERT_EQ(n.server.raft().role(), raft::Role::Leader);
    auto r = n.request(cmd(OpType::Put, 1, 1, "k", "v"));
    ASSERT_EQ(r.size(), 1u);
    EXPECT_EQ(r[0].status, Status::Ok);
    r = n.request(cmd(OpType::Get, 1, 2, "k"));
    ASSERT_EQ(r.size(), 1u);
    EXPECT_EQ(r[0].value, "v");
    EXPECT_EQ(r[0].seq, 2u);
}

TEST(Server, RetryOfAppliedCommandIsAnsweredWithoutANewEntry) {
    SingleNode n;
    n.request(cmd(OpType::Append, 1, 1, "k", "a"));
    const raft::Index before = n.server.raft().lastIndex();
    auto r = n.request(cmd(OpType::Append, 1, 1, "k", "a"));
    ASSERT_EQ(r.size(), 1u);
    EXPECT_EQ(r[0].status, Status::Ok);
    EXPECT_EQ(n.server.raft().lastIndex(), before);
    EXPECT_EQ(n.server.stateMachine().get("k"), "a");
}

TEST(Server, CommandLoggedTwiceIsAppliedOnceAndAnsweredOnce) {
    SingleNode n;
    // Two attempts land in the log before either is applied.
    n.server.handleRequest(ClientRequest{cmd(OpType::Append, 1, 1, "k", "a")});
    n.server.handleRequest(ClientRequest{cmd(OpType::Append, 1, 1, "k", "a")});
    auto out = n.server.poll();
    EXPECT_EQ(out.applied.size(), 2u);
    EXPECT_EQ(out.replies.size(), 1u);
    EXPECT_EQ(n.server.stateMachine().get("k"), "a");
}

TEST(Server, FollowerRedirectsToLeader) {
    raft::MemoryStorage s;
    Server follower(2, {1, 3}, s, raft::Config{10, 2, 64}, 1);
    follower.step(raft::Message{1, 2, 1, raft::AppendEntries{0, 0, {}, 0}});
    follower.poll();
    follower.handleRequest(ClientRequest{cmd(OpType::Get, 1, 1, "k")});
    auto r = follower.poll().replies;
    ASSERT_EQ(r.size(), 1u);
    EXPECT_EQ(r[0].status, Status::NotLeader);
    EXPECT_EQ(r[0].leaderHint, 1u);
}
