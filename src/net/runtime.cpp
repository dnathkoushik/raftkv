// src/net/runtime.cpp

#include "net/runtime.hpp"

#include "net/wire.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <map>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace net {

std::vector<Address> parseCluster(const std::string& spec) {
    std::vector<Address> out;
    std::size_t pos = 0;
    while (pos < spec.size()) {
        std::size_t end = spec.find(',', pos);
        if (end == std::string::npos) end = spec.size();
        const std::string item = spec.substr(pos, end - pos);
        const std::size_t eq = item.find('=');
        const std::size_t colon = item.rfind(':');
        if (eq == std::string::npos || colon == std::string::npos || colon < eq) {
            throw std::invalid_argument("bad cluster member '" + item + "' (want id=host:port)");
        }
        Address a;
        a.id = static_cast<raft::NodeId>(std::stoul(item.substr(0, eq)));
        a.host = item.substr(eq + 1, colon - eq - 1);
        a.port = static_cast<uint16_t>(std::stoul(item.substr(colon + 1)));
        if (a.id == raft::kNoNode) throw std::invalid_argument("node ids start at 1");
        out.push_back(a);
        pos = end + 1;
    }
    return out;
}

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::size_t kMaxSendBuffer = 32u << 20;

void setNonBlocking(int fd) { ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) | O_NONBLOCK); }

void setNoDelay(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}

sockaddr_in toSockaddr(const Address& a) {
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(a.port);
    if (::inet_pton(AF_INET, a.host.c_str(), &sa.sin_addr) != 1) {
        throw std::invalid_argument("not an IPv4 address: " + a.host);
    }
    return sa;
}

}  // namespace

struct Runtime::Impl {
    struct Conn {
        int fd = -1;
        std::string in;
        std::string out;
        raft::NodeId peer = raft::kNoNode;  // set for connections we opened to a peer
        bool connecting = false;
    };

    Impl(raft::NodeId self, std::vector<Address> cluster, raft::Storage& storage, raft::Config config,
         RuntimeOptions options)
        : self_(self), cluster_(std::move(cluster)), storage_(storage), opt_(options),
          server_(self, peersOf(self, cluster_), storage, config, seedFor(self)) {
        const Address* me = nullptr;
        for (const Address& a : cluster_) {
            if (a.id == self) me = &a;
        }
        if (me == nullptr) throw std::invalid_argument("--id is not in --cluster");
        listenFd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        int one = 1;
        ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        sockaddr_in sa = toSockaddr(*me);
        if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&sa), sizeof sa) != 0 || ::listen(listenFd_, 128) != 0) {
            throw std::runtime_error("cannot listen on " + me->host + ":" + std::to_string(me->port) + ": " +
                                     std::strerror(errno));
        }
        setNonBlocking(listenFd_);
    }

    ~Impl() {
        for (auto& [fd, c] : conns_) ::close(fd);
        if (listenFd_ >= 0) ::close(listenFd_);
    }

    static std::vector<raft::NodeId> peersOf(raft::NodeId self, const std::vector<Address>& cluster) {
        std::vector<raft::NodeId> out;
        for (const Address& a : cluster) {
            if (a.id != self) out.push_back(a.id);
        }
        return out;
    }

    static uint64_t seedFor(raft::NodeId self) {
        return static_cast<uint64_t>(Clock::now().time_since_epoch().count()) ^ (uint64_t{self} << 48);
    }

    void run(const std::atomic<bool>& stop) {
        auto nextTick = Clock::now();
        while (!stop.load()) {
            const auto now = Clock::now();
            if (now >= nextTick) {
                server_.tick();
                nextTick = now + std::chrono::milliseconds(opt_.tickMs);
            }
            flush();
            const int timeout = static_cast<int>(
                std::chrono::duration_cast<std::chrono::milliseconds>(nextTick - Clock::now()).count());
            waitAndRead(std::max(0, timeout));
        }
    }

    // Collects the server's output, makes its state durable, then queues the
    // output on the sockets.
    void flush() {
        kv::Server::Output out = server_.poll();
        storage_.sync();
        for (raft::Message& m : out.messages) sendToPeer(m);
        for (kv::ClientReply& r : out.replies) {
            auto it = clientConn_.find(r.clientId);
            if (it == clientConn_.end() || !conns_.contains(it->second)) continue;
            queue(conns_[it->second], frame(FrameType::Reply, encodeReply(r)));
        }
        reportRoleChange();
    }

    void reportRoleChange() {
        const raft::RaftNode& r = server_.raft();
        if (r.role() == lastRole_ && r.term() == lastTerm_) return;
        if (opt_.verbose && (r.role() != lastRole_ || r.role() == raft::Role::Leader)) {
            std::fprintf(stderr, "node %u: %s in term %llu\n", self_, raft::roleName(r.role()),
                         static_cast<unsigned long long>(r.term()));
        }
        lastRole_ = r.role();
        lastTerm_ = r.term();
    }

    void sendToPeer(const raft::Message& m) {
        int fd = peerConn_.contains(m.to) ? peerConn_[m.to] : connect(m.to);
        if (fd < 0) return;
        queue(conns_[fd], frame(FrameType::Raft, encodeMessage(m)));
    }

    void queue(Conn& c, const std::string& bytes) {
        if (c.out.size() + bytes.size() > kMaxSendBuffer) return;  // peer is not keeping up; Raft retries
        c.out += bytes;
    }

    int connect(raft::NodeId peer) {
        const auto now = Clock::now();
        if (now < retryAt_[peer]) return -1;
        retryAt_[peer] = now + std::chrono::milliseconds(200);
        const Address* addr = nullptr;
        for (const Address& a : cluster_) {
            if (a.id == peer) addr = &a;
        }
        if (addr == nullptr) return -1;
        const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        setNonBlocking(fd);
        setNoDelay(fd);
        sockaddr_in sa = toSockaddr(*addr);
        const int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&sa), sizeof sa);
        if (rc != 0 && errno != EINPROGRESS) {
            ::close(fd);
            return -1;
        }
        Conn c;
        c.fd = fd;
        c.peer = peer;
        c.connecting = rc != 0;
        conns_[fd] = std::move(c);
        peerConn_[peer] = fd;
        return fd;
    }

    void close(int fd) {
        auto it = conns_.find(fd);
        if (it == conns_.end()) return;
        if (it->second.peer != raft::kNoNode) peerConn_.erase(it->second.peer);
        // Forget clients that were using this connection; the fd number may
        // be reused by the next connection.
        std::erase_if(clientConn_, [fd](const auto& kv) { return kv.second == fd; });
        ::close(fd);
        conns_.erase(it);
    }

    void waitAndRead(int timeoutMs) {
        std::vector<pollfd> fds;
        fds.push_back(pollfd{listenFd_, POLLIN, 0});
        for (auto& [fd, c] : conns_) {
            short events = POLLIN;
            if (c.connecting || !c.out.empty()) events |= POLLOUT;
            fds.push_back(pollfd{fd, events, 0});
        }
        if (::poll(fds.data(), fds.size(), timeoutMs) <= 0) return;

        if (fds[0].revents & POLLIN) accept();
        for (std::size_t i = 1; i < fds.size(); ++i) {
            const int fd = fds[i].fd;
            if (fds[i].revents == 0 || !conns_.contains(fd)) continue;
            Conn& c = conns_[fd];
            if (c.connecting && (fds[i].revents & (POLLOUT | POLLERR | POLLHUP))) {
                int err = 0;
                socklen_t len = sizeof err;
                ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
                if (err != 0) {
                    close(fd);
                    continue;
                }
                c.connecting = false;
            }
            if ((fds[i].revents & (POLLIN | POLLHUP | POLLERR)) && !readFrom(fd)) {
                close(fd);
                continue;
            }
            if ((fds[i].revents & POLLOUT) && !c.connecting && !writeTo(c)) close(fd);
        }
    }

    void accept() {
        while (true) {
            const int fd = ::accept4(listenFd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) return;
            setNoDelay(fd);
            Conn c;
            c.fd = fd;
            conns_[fd] = std::move(c);
        }
    }

    // Returns false when the connection should be closed.
    bool readFrom(int fd) {
        char buf[1 << 16];
        while (true) {
            const ssize_t n = ::read(fd, buf, sizeof buf);
            if (n > 0) {
                conns_[fd].in.append(buf, static_cast<std::size_t>(n));
                continue;
            }
            if (n == 0) return false;
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            return false;
        }
        std::vector<Frame> frames;
        if (!takeFrames(conns_[fd].in, frames)) return false;
        for (Frame& f : frames) {
            if (f.type == FrameType::Raft) {
                if (auto m = decodeMessage(f.payload); m && m->to == self_) server_.step(*m);
            } else if (f.type == FrameType::Request) {
                if (auto c = kv::decodeCommand(f.payload)) {
                    clientConn_[c->clientId] = fd;
                    server_.handleRequest(kv::ClientRequest{std::move(*c)});
                }
            }
        }
        return true;
    }

    bool writeTo(Conn& c) {
        while (!c.out.empty()) {
            const ssize_t n = ::send(c.fd, c.out.data(), c.out.size(), MSG_NOSIGNAL);
            if (n > 0) {
                c.out.erase(0, static_cast<std::size_t>(n));
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
            return false;
        }
        return true;
    }

    const raft::NodeId self_;
    const std::vector<Address> cluster_;
    raft::Storage& storage_;
    const RuntimeOptions opt_;
    kv::Server server_;
    int listenFd_ = -1;
    std::map<int, Conn> conns_;
    std::map<raft::NodeId, int> peerConn_;
    std::map<raft::NodeId, Clock::time_point> retryAt_;
    std::map<uint64_t, int> clientConn_;
    raft::Role lastRole_ = raft::Role::Follower;
    raft::Term lastTerm_ = 0;
};

Runtime::Runtime(raft::NodeId self, std::vector<Address> cluster, raft::Storage& storage, raft::Config config,
                 RuntimeOptions options)
    : impl_(std::make_unique<Impl>(self, std::move(cluster), storage, config, options)) {}

Runtime::~Runtime() = default;

void Runtime::run(const std::atomic<bool>& stop) { impl_->run(stop); }

}  // namespace net
