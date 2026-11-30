// src/net/runtime.hpp
//
// Runs one replica over TCP: a single-threaded poll() loop that feeds the
// same kv::Server the simulator drives. Each loop iteration
//
//   1. waits for socket activity or the next tick;
//   2. hands every complete frame to the server (Raft messages to step(),
//      client requests to handleRequest()) and ticks it if a tick is due;
//   3. collects the server's output, calls storage.sync() once, and only then
//      queues the messages and replies, so nothing is sent that depends on
//      state that is not yet on disk.
//
// Peer connections are opened lazily and reopened after a failure; a message
// for a peer that is not connected, or whose send buffer is full, is dropped,
// which Raft tolerates (the leader retries on the next heartbeat).

#pragma once

#include "kv/server.hpp"
#include "raft/storage.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace net {

struct Address {
    raft::NodeId id = raft::kNoNode;
    std::string host;
    uint16_t port = 0;
};

// Parses "1=127.0.0.1:7001,2=127.0.0.1:7002,...". Throws on bad input.
std::vector<Address> parseCluster(const std::string& spec);

struct RuntimeOptions {
    int tickMs = 50;  // with the default raft::Config: elections after 0.5-1 s
    bool verbose = true;
};

class Runtime {
public:
    Runtime(raft::NodeId self, std::vector<Address> cluster, raft::Storage& storage, raft::Config config,
            RuntimeOptions options);
    ~Runtime();
    Runtime(const Runtime&) = delete;
    Runtime& operator=(const Runtime&) = delete;

    // Serves until `stop` becomes true.
    void run(const std::atomic<bool>& stop);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace net
