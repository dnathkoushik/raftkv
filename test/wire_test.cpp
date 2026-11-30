// test/wire_test.cpp

#include "net/runtime.hpp"
#include "net/wire.hpp"

#include <gtest/gtest.h>

using namespace net;

namespace {

void expectRoundTrip(const raft::Message& m) {
    const auto back = decodeMessage(encodeMessage(m));
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->from, m.from);
    EXPECT_EQ(back->to, m.to);
    EXPECT_EQ(back->term, m.term);
    EXPECT_EQ(back->payload.index(), m.payload.index());
    EXPECT_EQ(encodeMessage(*back), encodeMessage(m));
}

}  // namespace

TEST(Wire, EveryMessageTypeRoundTrips) {
    expectRoundTrip(raft::Message{1, 2, 7, raft::RequestVote{10, 6}});
    expectRoundTrip(raft::Message{2, 1, 7, raft::RequestVoteReply{true}});
    expectRoundTrip(
        raft::Message{1, 3, 8, raft::AppendEntries{4, 7, {{8, "a"}, {8, std::string("\0b", 2)}, {8, ""}}, 3}});
    expectRoundTrip(raft::Message{3, 1, 8, raft::AppendEntriesReply{false, 0, 5, 6}});
}

TEST(Wire, RejectsTruncatedAndPaddedMessages) {
    const std::string bytes = encodeMessage(raft::Message{1, 3, 8, raft::AppendEntries{4, 7, {{8, "abc"}}, 3}});
    for (std::size_t n = 0; n < bytes.size(); ++n) EXPECT_FALSE(decodeMessage(bytes.substr(0, n))) << n;
    EXPECT_FALSE(decodeMessage(bytes + "!"));
}

TEST(Wire, ReplyRoundTrips) {
    const kv::ClientReply r{42, 7, kv::Status::NotLeader, "v", 3};
    const auto back = decodeReply(encodeReply(r));
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->clientId, 42u);
    EXPECT_EQ(back->seq, 7u);
    EXPECT_EQ(back->status, kv::Status::NotLeader);
    EXPECT_EQ(back->value, "v");
    EXPECT_EQ(back->leaderHint, 3u);
}

TEST(Wire, FramesSplitAcrossReadsAreReassembled) {
    const std::string stream = frame(FrameType::Request, "first") + frame(FrameType::Raft, "second");
    std::string buffer;
    std::vector<Frame> got;
    for (char c : stream) {  // one byte per read, the worst case
        buffer.push_back(c);
        ASSERT_TRUE(takeFrames(buffer, got));
    }
    ASSERT_EQ(got.size(), 2u);
    EXPECT_EQ(got[0].type, FrameType::Request);
    EXPECT_EQ(got[0].payload, "first");
    EXPECT_EQ(got[1].type, FrameType::Raft);
    EXPECT_EQ(got[1].payload, "second");
    EXPECT_TRUE(buffer.empty());
}

TEST(Wire, MalformedStreamsAreRejected) {
    std::vector<Frame> got;
    std::string unknownType = frame(FrameType::Raft, "x");
    unknownType[4] = 9;
    EXPECT_FALSE(takeFrames(unknownType, got));
    std::string huge("\xff\xff\xff\xff", 4);
    EXPECT_FALSE(takeFrames(huge, got));
}

TEST(Wire, ParsesClusterSpec) {
    const auto c = parseCluster("1=127.0.0.1:7001,2=10.0.0.2:7002");
    ASSERT_EQ(c.size(), 2u);
    EXPECT_EQ(c[1].id, 2u);
    EXPECT_EQ(c[1].host, "10.0.0.2");
    EXPECT_EQ(c[1].port, 7002);
    EXPECT_THROW(parseCluster("1-127.0.0.1"), std::invalid_argument);
    EXPECT_THROW(parseCluster("0=127.0.0.1:1"), std::invalid_argument);
}
