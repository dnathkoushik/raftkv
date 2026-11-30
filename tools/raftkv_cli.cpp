// tools/raftkv_cli.cpp
//
// A command-line client.
//
//   raftkv_cli --cluster 1=127.0.0.1:7001,... get KEY
//   raftkv_cli --cluster ... put KEY VALUE
//   raftkv_cli --cluster ... append KEY VALUE
//
// It sends the command to some replica, follows "not leader" redirects, and
// on a timeout tries the next replica, always with the same client id and
// sequence number, so a retry that reaches the log twice is applied once.
// Exits 0 on success, 1 if no answer came within --timeout-ms (default
// 10000), 2 on bad usage. A get prints the value; put and append print OK.

#include "kv/command.hpp"
#include "net/runtime.hpp"
#include "net/wire.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>

namespace {

using Clock = std::chrono::steady_clock;

[[noreturn]] void usage(const char* argv0) {
    std::fprintf(stderr,
                 "usage: %s --cluster id=host:port,... [--timeout-ms N] get KEY | put KEY VALUE | append KEY VALUE\n",
                 argv0);
    std::exit(2);
}

// Sends one request to one replica and waits up to `waitMs` for its reply.
std::optional<kv::ClientReply> ask(const net::Address& a, const std::string& request, int waitMs) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return std::nullopt;
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    timeval tv{waitMs / 1000, (waitMs % 1000) * 1000};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(a.port);
    std::optional<kv::ClientReply> result;
    if (::inet_pton(AF_INET, a.host.c_str(), &sa.sin_addr) == 1 &&
        ::connect(fd, reinterpret_cast<sockaddr*>(&sa), sizeof sa) == 0 &&
        ::send(fd, request.data(), request.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(request.size())) {
        std::string in;
        std::vector<net::Frame> frames;
        char buf[1 << 16];
        while (frames.empty()) {
            const ssize_t n = ::read(fd, buf, sizeof buf);
            if (n <= 0) break;  // closed, or SO_RCVTIMEO expired
            in.append(buf, static_cast<std::size_t>(n));
            if (!net::takeFrames(in, frames)) break;
        }
        for (const net::Frame& f : frames) {
            if (f.type == net::FrameType::Reply) result = net::decodeReply(f.payload);
        }
    }
    ::close(fd);
    return result;
}

}  // namespace

int main(int argc, char** argv) {
    std::string cluster;
    int timeoutMs = 10000;
    std::vector<std::string> words;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--cluster" && i + 1 < argc) cluster = argv[++i];
        else if (a == "--timeout-ms" && i + 1 < argc) timeoutMs = std::atoi(argv[++i]);
        else words.emplace_back(a);
    }
    if (cluster.empty() || words.empty()) usage(argv[0]);

    kv::Command cmd;
    if (words[0] == "get" && words.size() == 2) cmd.type = kv::OpType::Get;
    else if (words[0] == "put" && words.size() == 3) cmd.type = kv::OpType::Put;
    else if (words[0] == "append" && words.size() == 3) cmd.type = kv::OpType::Append;
    else usage(argv[0]);
    cmd.key = words[1];
    if (words.size() == 3) cmd.value = words[2];

    std::vector<net::Address> nodes;
    try {
        nodes = net::parseCluster(cluster);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "%s\n", e.what());
        return 2;
    }
    std::random_device rd;
    cmd.clientId = (static_cast<uint64_t>(rd()) << 32) | rd();
    cmd.seq = 1;
    const std::string request = net::frame(net::FrameType::Request, kv::encode(cmd));

    std::size_t target = rd() % nodes.size();
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeoutMs);
    while (Clock::now() < deadline) {
        const std::optional<kv::ClientReply> r = ask(nodes[target], request, 1000);
        if (r && r->clientId == cmd.clientId && r->seq == cmd.seq) {
            if (r->status == kv::Status::Ok) {
                std::printf("%s\n", cmd.type == kv::OpType::Get ? r->value.c_str() : "OK");
                return 0;
            }
            bool redirected = false;
            for (std::size_t i = 0; i < nodes.size(); ++i) {
                if (nodes[i].id == r->leaderHint && i != target) {
                    target = i;
                    redirected = true;
                }
            }
            if (redirected) continue;
            ::usleep(100'000);  // no leader yet
        }
        target = (target + 1) % nodes.size();
    }
    std::fprintf(stderr, "no answer within %d ms\n", timeoutMs);
    return 1;
}
