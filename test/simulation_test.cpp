// test/simulation_test.cpp
//
// Runs the deterministic cluster simulation over fixed seed ranges in a few
// configurations. Each run checks election safety, leader completeness,
// state machine safety and log matching as it goes, and liveness,
// convergence and linearizability at the end (see src/sim/cluster.hpp).
// CI runs many more seeds through tools/raftkv_sim.

#include "sim/cluster.hpp"

#include <gtest/gtest.h>

using namespace sim;

namespace {

void runSeeds(Options o, uint64_t first, uint64_t last) {
    Stats total;
    for (uint64_t seed = first; seed <= last; ++seed) {
        o.seed = seed;
        const Result r = simulate(o);
        ASSERT_TRUE(r.ok) << r.failure;
        total.opsCompleted += r.stats.opsCompleted;
        total.crashes += r.stats.crashes;
        total.partitions += r.stats.partitions;
        total.leadersElected += r.stats.leadersElected;
    }
    // Guard against a vacuous pass: work happened and faults were injected.
    EXPECT_GT(total.opsCompleted, 50 * (last - first + 1));
    EXPECT_GT(total.leadersElected, last - first + 1);
    if (o.crashes) {
        EXPECT_GT(total.crashes, 0u);
    }
    if (o.partitions && o.nodes > 1) {
        EXPECT_GT(total.partitions, 0u);
    }
}

}  // namespace

TEST(Simulation, SameSeedReplaysTheSameRun) {
    Options o;
    o.seed = 7;
    const Result a = simulate(o);
    const Result b = simulate(o);
    ASSERT_TRUE(a.ok) << a.failure;
    ASSERT_EQ(a.history.size(), b.history.size());
    for (std::size_t i = 0; i < a.history.size(); ++i) {
        ASSERT_EQ(describe(a.history[i]), describe(b.history[i])) << i;
    }
    EXPECT_EQ(a.stats.messagesSent, b.stats.messagesSent);
    EXPECT_EQ(a.stats.entriesCommitted, b.stats.entriesCommitted);

    o.seed = 8;
    EXPECT_NE(simulate(o).stats.messagesSent, a.stats.messagesSent);
}

TEST(Simulation, FiveNodes) { runSeeds(Options{}, 1, 40); }

TEST(Simulation, ThreeNodes) {
    Options o;
    o.nodes = 3;
    runSeeds(o, 1, 40);
}

TEST(Simulation, OneEntryPerAppend) {
    // Splits the batches that would otherwise carry an inherited entry and
    // the new leader's no-op together.
    Options o;
    o.raft.maxEntriesPerMessage = 1;
    runSeeds(o, 1, 20);
}

TEST(Simulation, CrashesRightAfterStateChanges) {
    // Crashes timed to land just after a node votes, wins, or commits, which
    // is where a lost vote or a premature commit would show.
    Options o;
    o.crashAfterTransition = 0.2;
    o.raft.maxEntriesPerMessage = 1;
    runSeeds(o, 1, 40);
}

TEST(Simulation, HeavyFaults) {
    Options o;
    o.faultEveryMs = 300;
    o.dropRate = 0.10;
    o.duplicateRate = 0.05;
    o.maxDelayMs = 40;
    runSeeds(o, 1, 20);
}

TEST(Simulation, ManyClientsOneKey) {
    Options o;
    o.clients = 8;
    o.keys = 1;
    runSeeds(o, 1, 10);
}

TEST(Simulation, SingleNodeWithCrashes) {
    Options o;
    o.nodes = 1;
    runSeeds(o, 1, 5);
}
