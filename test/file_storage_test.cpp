// test/file_storage_test.cpp
//
// FileStorage must give back exactly what was written before a "crash"
// (destroying the object and opening the directory again), and must recover
// from a log whose tail was cut off mid-write.

#include "raft/file_storage.hpp"
#include "raft/node.hpp"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>

using namespace raft;
namespace fs = std::filesystem;

namespace {

class FileStorageTest : public ::testing::Test {
protected:
    void SetUp() override {
        char tmpl[] = "/tmp/raftkv-storage-XXXXXX";
        ASSERT_NE(::mkdtemp(tmpl), nullptr);
        dir_ = tmpl;
    }
    void TearDown() override { fs::remove_all(dir_); }

    std::string dir_;
};

std::vector<Entry> entries(Term term, std::initializer_list<const char*> data) {
    std::vector<Entry> out;
    for (const char* d : data) out.push_back(Entry{term, d});
    return out;
}

}  // namespace

TEST_F(FileStorageTest, EmptyDirectoryLoadsAsEmpty) {
    FileStorage s(dir_ + "/fresh");
    EXPECT_EQ(s.load().hardState, HardState{});
    EXPECT_TRUE(s.load().log.empty());
}

TEST_F(FileStorageTest, StateSurvivesReopening) {
    {
        FileStorage s(dir_);
        s.saveHardState(HardState{3, 2});
        s.append(1, entries(1, {"a", "b"}));
        s.append(3, entries(3, {"c"}));
        s.sync();
    }
    FileStorage s(dir_);
    const PersistedState p = s.load();
    EXPECT_EQ(p.hardState, (HardState{3, 2}));
    ASSERT_EQ(p.log.size(), 3u);
    EXPECT_EQ(p.log[2], (Entry{3, "c"}));
    EXPECT_EQ(s.recoveredTornBytes(), 0u);
}

TEST_F(FileStorageTest, TruncationSurvivesReopening) {
    {
        FileStorage s(dir_);
        s.append(1, entries(1, {"a", "b", "c", "d"}));
        s.truncateFrom(2);
        s.append(2, entries(2, {"x"}));
        s.sync();
    }
    FileStorage s(dir_);
    const PersistedState p = s.load();
    ASSERT_EQ(p.log.size(), 2u);
    EXPECT_EQ(p.log[0], (Entry{1, "a"}));
    EXPECT_EQ(p.log[1], (Entry{2, "x"}));
}

TEST_F(FileStorageTest, TornTailIsCutOffAndLaterAppendsStillWork) {
    {
        FileStorage s(dir_);
        s.append(1, entries(1, {"kept", "torn"}));
        s.sync();
    }
    // Simulate a crash in the middle of writing the second record.
    const auto size = fs::file_size(dir_ + "/log");
    fs::resize_file(dir_ + "/log", size - 3);
    {
        FileStorage s(dir_);
        EXPECT_GT(s.recoveredTornBytes(), 0u);
        ASSERT_EQ(s.load().log.size(), 1u);
        s.append(2, entries(1, {"after"}));
        s.sync();
    }
    FileStorage s(dir_);
    EXPECT_EQ(s.recoveredTornBytes(), 0u);
    ASSERT_EQ(s.load().log.size(), 2u);
    EXPECT_EQ(s.load().log[1].data, "after");
}

TEST_F(FileStorageTest, CorruptRecordEndsTheLog) {
    {
        FileStorage s(dir_);
        s.append(1, entries(1, {"one", "two", "three"}));
        s.sync();
    }
    // Flip a byte inside the last record's payload.
    std::fstream f(dir_ + "/log", std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(-2, std::ios::end);
    f.put('X');
    f.close();
    FileStorage s(dir_);
    EXPECT_EQ(s.load().log.size(), 2u);
    EXPECT_GT(s.recoveredTornBytes(), 0u);
}

TEST_F(FileStorageTest, CorruptHardStateIsAnError) {
    {
        FileStorage s(dir_);
        s.saveHardState(HardState{5, 1});
    }
    std::fstream f(dir_ + "/hardstate", std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(-1, std::ios::end);
    f.put('X');
    f.close();
    EXPECT_THROW(FileStorage s(dir_), std::runtime_error);
}

TEST_F(FileStorageTest, RaftNodeRestartsFromDisk) {
    {
        FileStorage s(dir_);
        RaftNode n(1, {}, s, Config{}, 1);
        for (int t = 0; t < 40 && n.role() != Role::Leader; ++t) n.tick();
        ASSERT_EQ(n.role(), Role::Leader);
        n.propose("x");
        n.propose("y");
        s.sync();
    }
    FileStorage s(dir_);
    RaftNode n(1, {}, s, Config{}, 2);
    EXPECT_EQ(n.term(), 1u);
    EXPECT_EQ(n.votedFor(), 1u);
    ASSERT_EQ(n.lastIndex(), 3u);
    EXPECT_EQ(n.entryAt(3).data, "y");
}
