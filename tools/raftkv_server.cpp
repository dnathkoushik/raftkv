// tools/raftkv_server.cpp
//
// One RaftKV replica.
//
//   raftkv_server --id 1 --cluster 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
//                 --data ./data/1 [--tick-ms 50] [--quiet]
//
// Every replica gets the same --cluster list. Clients may connect to any
// replica; followers answer with the leader's id.

#include "net/runtime.hpp"
#include "raft/file_storage.hpp"

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <string>
#include <string_view>

namespace {

std::atomic<bool> stopRequested{false};

void onSignal(int) { stopRequested.store(true); }

[[noreturn]] void usage(const char* argv0) {
    std::fprintf(stderr, "usage: %s --id N --cluster id=host:port,... --data DIR [--tick-ms N] [--quiet]\n", argv0);
    std::exit(2);
}

}  // namespace

int main(int argc, char** argv) {
    unsigned long id = 0;
    std::string cluster, data;
    net::RuntimeOptions options;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        auto value = [&]() -> const char* {
            if (i + 1 >= argc) usage(argv[0]);
            return argv[++i];
        };
        if (a == "--id") id = std::strtoul(value(), nullptr, 10);
        else if (a == "--cluster") cluster = value();
        else if (a == "--data") data = value();
        else if (a == "--tick-ms") options.tickMs = std::atoi(value());
        else if (a == "--quiet") options.verbose = false;
        else usage(argv[0]);
    }
    if (id == 0 || cluster.empty() || data.empty() || options.tickMs <= 0) usage(argv[0]);

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    try {
        raft::FileStorage storage(data);
        if (storage.recoveredTornBytes() > 0) {
            std::fprintf(stderr, "node %lu: cut %zu bytes of torn log tail\n", id, storage.recoveredTornBytes());
        }
        const raft::PersistedState s = storage.load();
        std::fprintf(stderr, "node %lu: starting with term %llu and %zu log entries\n", id,
                     static_cast<unsigned long long>(s.hardState.term), s.log.size());
        net::Runtime runtime(static_cast<raft::NodeId>(id), net::parseCluster(cluster), storage, raft::Config{},
                             options);
        runtime.run(stopRequested);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "node %lu: %s\n", id, e.what());
        return 1;
    }
    return 0;
}
