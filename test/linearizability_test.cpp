// test/linearizability_test.cpp
//
// The checker is the oracle for the simulator, so it gets its own tests:
// hand-written histories with a known answer, and large random histories
// that are linearizable by construction (and stop being so after one
// corruption).

#include "sim/linearizability.hpp"
#include "util/rng.hpp"

#include <gtest/gtest.h>

using namespace sim;
using kv::OpType;

namespace {

Operation put(int c, std::string k, std::string v, uint64_t a, uint64_t b) {
    return Operation{c, OpType::Put, std::move(k), std::move(v), {}, a, b};
}
Operation append(int c, std::string k, std::string v, uint64_t a, uint64_t b) {
    return Operation{c, OpType::Append, std::move(k), std::move(v), {}, a, b};
}
Operation get(int c, std::string k, std::string out, uint64_t a, uint64_t b) {
    return Operation{c, OpType::Get, std::move(k), {}, std::move(out), a, b};
}

bool linearizable(const std::vector<Operation>& h) { return checkLinearizable(h).ok; }

}  // namespace

TEST(Linearizability, EmptyHistory) { EXPECT_TRUE(linearizable({})); }

TEST(Linearizability, SequentialReadsSeeTheLatestWrite) {
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 10), get(2, "x", "a", 20, 30)}));
    EXPECT_FALSE(linearizable({put(1, "x", "a", 0, 10), get(2, "x", "", 20, 30)}));
    EXPECT_TRUE(linearizable({get(2, "x", "", 0, 10), put(1, "x", "a", 20, 30)}));
}

TEST(Linearizability, ConcurrentReadMaySeeEitherValue) {
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 100), get(2, "x", "a", 10, 20)}));
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 100), get(2, "x", "", 10, 20)}));
    // Touching intervals count as concurrent.
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 10), get(2, "x", "", 10, 20)}));
}

TEST(Linearizability, ReadsCannotGoBackInTime) {
    // The second read starts after the first one returned "a", so it cannot
    // see the value from before the write. This is the stale read a deposed
    // leader would produce if it answered gets from its own map.
    EXPECT_FALSE(linearizable({put(1, "x", "a", 0, 100), get(2, "x", "a", 10, 20), get(3, "x", "", 30, 40)}));
}

TEST(Linearizability, ConcurrentWritesNeedOneConsistentOrder) {
    const auto w1 = put(1, "x", "a", 0, 100);
    const auto w2 = put(2, "x", "b", 0, 100);
    EXPECT_TRUE(linearizable({w1, w2, get(3, "x", "a", 110, 120), get(3, "x", "a", 130, 140)}));
    EXPECT_FALSE(linearizable({w1, w2, get(3, "x", "a", 110, 120), get(4, "x", "b", 130, 140)}));
}

TEST(Linearizability, PendingWriteMayTakeEffectOrNot) {
    const auto pending = put(1, "x", "a", 0, kPending);
    EXPECT_TRUE(linearizable({pending, get(2, "x", "", 10, 20)}));
    EXPECT_TRUE(linearizable({pending, get(2, "x", "a", 10, 20)}));
    EXPECT_TRUE(linearizable({pending, get(2, "x", "", 10, 20), get(2, "x", "a", 30, 40)}));
    // But once seen it cannot be unseen.
    EXPECT_FALSE(linearizable({pending, get(2, "x", "a", 10, 20), get(2, "x", "", 30, 40)}));
}

TEST(Linearizability, PendingWriteCannotTakeEffectBeforeItsInvocation) {
    EXPECT_FALSE(linearizable({get(2, "x", "a", 0, 10), put(1, "x", "a", 20, kPending)}));
}

TEST(Linearizability, AppendAppliedTwiceIsCaught) {
    // A client retried its append and both copies took effect.
    EXPECT_FALSE(linearizable({append(1, "x", "a;", 0, 50), get(2, "x", "a;a;", 60, 70)}));
    EXPECT_TRUE(linearizable({append(1, "x", "a;", 0, 50), get(2, "x", "a;", 60, 70)}));
}

TEST(Linearizability, KeysAreIndependent) {
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 10), put(1, "y", "b", 20, 30), get(2, "x", "a", 40, 50),
                              get(2, "y", "b", 40, 50)}));
    const auto r = checkLinearizable({put(1, "x", "a", 0, 10), get(2, "y", "a", 20, 30)});
    EXPECT_FALSE(r.ok);
    EXPECT_EQ(r.key, "y");
    EXPECT_NE(r.detail.find("client 2 get(y)"), std::string::npos);
}

TEST(Linearizability, PendingGetsAreIgnored) {
    EXPECT_TRUE(linearizable({put(1, "x", "a", 0, 10), get(2, "x", "garbage", 20, kPending)}));
}

namespace {

// Runs `ops` operations from `clients` clients one at a time in a random
// order against a real map, then gives each operation a random interval
// around the instant it ran. The result is linearizable by construction.
std::vector<Operation> randomHistory(uint64_t seed, int clients, int ops, int keys) {
    util::Rng rng(seed);
    std::vector<std::string> value(static_cast<std::size_t>(keys));
    std::vector<Operation> h;
    std::vector<uint64_t> busyUntil(static_cast<std::size_t>(clients), 0);
    uint64_t now = 0;
    for (int i = 0; i < ops; ++i) {
        now += rng.between(1, 3);
        // Pick a client that is free at this instant: each client has at
        // most one operation outstanding.
        int c = static_cast<int>(rng.between(0, static_cast<uint64_t>(clients - 1)));
        for (int tries = 0; tries < clients && busyUntil[static_cast<std::size_t>(c)] >= now; ++tries) {
            c = (c + 1) % clients;
        }
        if (busyUntil[static_cast<std::size_t>(c)] >= now) continue;
        const int k = static_cast<int>(rng.between(0, static_cast<uint64_t>(keys - 1)));
        std::string& v = value[static_cast<std::size_t>(k)];
        Operation op;
        op.client = c;
        op.key = "k" + std::to_string(k);
        const uint64_t lo = now - std::min<uint64_t>(now - busyUntil[static_cast<std::size_t>(c)] - 1, rng.between(0, 20));
        op.invoke = lo;
        op.complete = now + rng.between(0, 20);
        switch (rng.between(0, 2)) {
            case 0:
                op.type = OpType::Get;
                op.output = v;
                break;
            case 1:
                op.type = OpType::Put;
                op.input = "c" + std::to_string(c) + "." + std::to_string(i);
                v = op.input;
                break;
            default:
                op.type = OpType::Append;
                op.input = std::to_string(i) + ";";
                v += op.input;
                break;
        }
        busyUntil[static_cast<std::size_t>(c)] = op.complete;
        h.push_back(std::move(op));
    }
    return h;
}

}  // namespace

TEST(Linearizability, RandomLinearizableHistoriesPass) {
    for (uint64_t seed = 1; seed <= 30; ++seed) {
        const auto h = randomHistory(seed, 5, 600, 3);
        const auto r = checkLinearizable(h);
        ASSERT_TRUE(r.ok) << "seed " << seed << "\n" << r.detail;
        EXPECT_FALSE(r.gaveUp);
        EXPECT_GT(r.operations, 400u);
    }
}

TEST(Linearizability, OneCorruptedReadIsCaught) {
    int caught = 0;
    for (uint64_t seed = 1; seed <= 30; ++seed) {
        auto h = randomHistory(seed, 5, 600, 3);
        for (Operation& op : h) {
            if (op.type == OpType::Get && !op.output.empty()) {
                op.output += "!";  // a value nobody ever wrote
                break;
            }
        }
        caught += !checkLinearizable(h).ok;
    }
    EXPECT_EQ(caught, 30);
}
