// tools/raftkv_sim.cpp
//
// Runs the cluster simulation over a range of seeds and reports failures.
//
//   raftkv_sim --seeds 1-1000 [--nodes 5] [--clients 4] [--keys 3]
//              [--run-ms 20000] [--settle-ms 10000] [--drop 0.02] [--dup 0.01]
//              [--fault-every-ms 1000] [--no-partitions] [--no-crashes]
//              [--crash-after-transition P] [--max-entries N]
//              [--trace N] [--jobs N] [--max-failures N]
//
// Every seed is independent and deterministic, so seeds run in parallel and
// a failing seed can be rerun alone with --seed N --trace 200.
//
// Exit status: 0 if every seed passed, 1 if any failed, 2 on bad usage.

#include "sim/cluster.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

[[noreturn]] void usage(const char* argv0) {
    std::fprintf(stderr,
                 "usage: %s [--seed N | --seeds A-B] [--nodes N] [--clients N] [--keys N]\n"
                 "          [--run-ms N] [--settle-ms N] [--drop P] [--dup P] [--fault-every-ms N]\n"
                 "          [--no-partitions] [--no-crashes] [--crash-after-transition P] [--max-entries N]\n"
                 "          [--trace N] [--jobs N]"
                 "          [--max-failures N]\n",
                 argv0);
    std::exit(2);
}

}  // namespace

int main(int argc, char** argv) {
    sim::Options base;
    uint64_t firstSeed = 1, lastSeed = 100;
    unsigned jobs = std::max(1u, std::thread::hardware_concurrency());
    std::size_t maxFailures = 5;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        auto value = [&]() -> const char* {
            if (i + 1 >= argc) usage(argv[0]);
            return argv[++i];
        };
        if (a == "--seed") firstSeed = lastSeed = std::strtoull(value(), nullptr, 10);
        else if (a == "--seeds") {
            const std::string v = value();
            const auto dash = v.find('-');
            if (dash == std::string::npos) usage(argv[0]);
            firstSeed = std::strtoull(v.substr(0, dash).c_str(), nullptr, 10);
            lastSeed = std::strtoull(v.substr(dash + 1).c_str(), nullptr, 10);
        } else if (a == "--nodes") base.nodes = std::atoi(value());
        else if (a == "--clients") base.clients = std::atoi(value());
        else if (a == "--keys") base.keys = std::atoi(value());
        else if (a == "--run-ms") base.runMs = std::strtoull(value(), nullptr, 10);
        else if (a == "--settle-ms") base.settleMs = std::strtoull(value(), nullptr, 10);
        else if (a == "--drop") base.dropRate = std::atof(value());
        else if (a == "--dup") base.duplicateRate = std::atof(value());
        else if (a == "--fault-every-ms") base.faultEveryMs = std::strtoull(value(), nullptr, 10);
        else if (a == "--no-partitions") base.partitions = false;
        else if (a == "--no-crashes") base.crashes = false;
        else if (a == "--crash-after-transition") base.crashAfterTransition = std::atof(value());
        else if (a == "--max-entries") base.raft.maxEntriesPerMessage = std::strtoull(value(), nullptr, 10);
        else if (a == "--trace") base.traceEvents = std::strtoull(value(), nullptr, 10);
        else if (a == "--jobs") jobs = static_cast<unsigned>(std::max(1, std::atoi(value())));
        else if (a == "--max-failures") maxFailures = std::strtoull(value(), nullptr, 10);
        else usage(argv[0]);
    }
    if (lastSeed < firstSeed) usage(argv[0]);

    const std::size_t n = lastSeed - firstSeed + 1;
    std::vector<sim::Result> results(n);
    std::atomic<std::size_t> next{0};
    const auto t0 = std::chrono::steady_clock::now();
    std::vector<std::thread> pool;
    for (unsigned j = 0; j < std::min<std::size_t>(jobs, n); ++j) {
        pool.emplace_back([&] {
            for (std::size_t k; (k = next.fetch_add(1)) < n;) {
                sim::Options o = base;
                o.seed = firstSeed + k;
                results[k] = sim::simulate(o);
                results[k].history.clear();
                results[k].history.shrink_to_fit();
            }
        });
    }
    for (std::thread& t : pool) t.join();
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

    sim::Stats total;
    std::size_t failures = 0;
    for (const sim::Result& r : results) {
        if (!r.ok && failures++ < maxFailures) std::printf("FAIL %s\n", r.failure.c_str());
        total.opsCompleted += r.stats.opsCompleted;
        total.leadersElected += r.stats.leadersElected;
        total.maxTerm = std::max(total.maxTerm, r.stats.maxTerm);
        total.partitions += r.stats.partitions;
        total.crashes += r.stats.crashes;
        total.messagesSent += r.stats.messagesSent;
        total.messagesDropped += r.stats.messagesDropped;
        total.entriesCommitted += r.stats.entriesCommitted;
    }
    std::printf(
        "%zu seeds (%llu-%llu), %d nodes, %d clients: %zu failed\n"
        "  %llu client operations checked for linearizability, %llu entries committed\n"
        "  %llu leaders elected (highest term %llu), %llu partitions, %llu crashes\n"
        "  %llu messages sent, %llu dropped; %.1f s wall time\n",
        n, static_cast<unsigned long long>(firstSeed), static_cast<unsigned long long>(lastSeed), base.nodes,
        base.clients, failures, static_cast<unsigned long long>(total.opsCompleted),
        static_cast<unsigned long long>(total.entriesCommitted), static_cast<unsigned long long>(total.leadersElected),
        static_cast<unsigned long long>(total.maxTerm), static_cast<unsigned long long>(total.partitions),
        static_cast<unsigned long long>(total.crashes), static_cast<unsigned long long>(total.messagesSent),
        static_cast<unsigned long long>(total.messagesDropped), seconds);
    return failures == 0 ? 0 : 1;
}
