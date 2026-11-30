// src/sim/cluster.cpp

#include "sim/cluster.hpp"

#include "kv/server.hpp"
#include "util/rng.hpp"

#include <algorithm>
#include <deque>
#include <map>
#include <memory>
#include <sstream>
#include <variant>

namespace sim {

namespace {

// ------------------------------------------------------------------ events

struct Deliver {  // node -> node
    raft::Message m;
};
struct ToNode {  // client -> node
    int node;
    kv::ClientRequest request;
};
struct ToClient {  // node -> client
    int client;
    kv::ClientReply reply;
};
struct Tick {
    int node;
    uint64_t incarnation;  // ticks scheduled before a crash are ignored
};
struct ClientWake {  // start the next operation, or retry the current one
    int client;
    uint64_t token;  // ignored unless it matches the client's current token
};
struct Fault {};
struct Restart {
    int node;
};
struct EndFaults {};
struct Audit {};

using Event = std::variant<Deliver, ToNode, ToClient, Tick, ClientWake, Fault, Restart, EndFaults, Audit>;

// The queue orders small keys; the events themselves sit in a slab so the
// heap never moves message payloads around.
struct Key {
    uint64_t time;
    uint64_t seq;  // ties break in scheduling order, so runs are deterministic
    uint32_t slot;
};

struct Later {
    bool operator()(const Key& a, const Key& b) const { return a.time != b.time ? a.time > b.time : a.seq > b.seq; }
};

// ------------------------------------------------------------- simulation

class Simulation {
public:
    explicit Simulation(const Options& o) : opt_(o), rng_(o.seed) {
        for (int i = 0; i < opt_.nodes; ++i) {
            Node n;
            n.storage = std::make_unique<raft::MemoryStorage>();
            n.tickMs = opt_.tickMs * rng_.between(90, 110) / 100;  // clock drift
            if (n.tickMs == 0) n.tickMs = 1;
            nodes_.push_back(std::move(n));
        }
        for (int i = 0; i < opt_.nodes; ++i) start(i);
        for (int c = 0; c < opt_.clients; ++c) {
            Client client;
            client.id = static_cast<uint64_t>(c + 1);
            clients_.push_back(std::move(client));
            clients_.back().target = static_cast<int>(rng_.between(0, static_cast<uint64_t>(opt_.nodes - 1)));
            at(rng_.between(0, 50), ClientWake{c, 0});
        }
        if (opt_.partitions || opt_.crashes) at(faultGap(), Fault{});
        at(opt_.runMs, EndFaults{});
        at(500, Audit{});
    }

    Result run() {
        const uint64_t end = opt_.runMs + opt_.settleMs;
        while (!queue_.empty() && failure_.empty()) {
            if (queue_.front().time > end) break;
            std::pop_heap(queue_.begin(), queue_.end(), Later{});
            const Key k = queue_.back();
            queue_.pop_back();
            now_ = k.time;
            Event event = std::move(slab_[k.slot]);
            free_.push_back(k.slot);
            try {
                std::visit([&](auto& e) { handle(e); }, event);
            } catch (const raft::InvariantViolation& e) {
                fail(std::string("invariant inside the core: ") + e.what());
            }
        }
        if (failure_.empty()) finalChecks();

        Result r;
        r.ok = failure_.empty();
        r.failure = failure_;
        if (!r.ok && opt_.traceEvents > 0) {
            r.failure += "\nlast events:\n";
            for (const std::string& line : trace_) r.failure += "  " + line + "\n";
        }
        stats_.entriesCommitted = committed_.size();
        for (const Operation& op : history_) stats_.opsPending += op.complete == kPending;
        r.stats = stats_;
        r.history = std::move(history_);
        return r;
    }

private:
    struct Node {
        std::unique_ptr<raft::MemoryStorage> storage;
        std::unique_ptr<kv::Server> server;  // null while crashed
        uint64_t incarnation = 0;
        uint64_t tickMs = 10;
        int side = 0;  // nodes on different sides of a partition cannot talk
    };

    struct Client {
        uint64_t id = 0;
        uint64_t seq = 0;
        bool busy = false;
        std::size_t op = 0;  // index into history_
        kv::Command command;
        int target = 0;
        uint64_t token = 0;
    };

    // -------------------------------------------------------- scheduling

    void at(uint64_t time, Event e) {
        uint32_t slot;
        if (free_.empty()) {
            slot = static_cast<uint32_t>(slab_.size());
            slab_.push_back(std::move(e));
        } else {
            slot = free_.back();
            free_.pop_back();
            slab_[slot] = std::move(e);
        }
        queue_.push_back(Key{time, nextSeq_++, slot});
        std::push_heap(queue_.begin(), queue_.end(), Later{});
    }
    void after(uint64_t delay, Event e) { at(now_ + delay, std::move(e)); }
    uint64_t netDelay() { return rng_.between(opt_.minDelayMs, opt_.maxDelayMs); }
    uint64_t faultGap() { return rng_.between(opt_.faultEveryMs / 2, opt_.faultEveryMs * 3 / 2); }

    // Records a trace line; `line` only runs when tracing is on.
    template <class F>
    void note(F&& line) {
        if (opt_.traceEvents == 0) return;
        trace_.push_back(std::to_string(now_) + " ms: " + std::string(line()));
        if (trace_.size() > opt_.traceEvents) trace_.pop_front();
    }

    void fail(const std::string& what) {
        if (!failure_.empty()) return;
        std::ostringstream o;
        o << "seed " << opt_.seed << " at " << now_ << " ms: " << what;
        failure_ = o.str();
    }

    // ------------------------------------------------------------- nodes

    static raft::NodeId idOf(int node) { return static_cast<raft::NodeId>(node + 1); }

    void start(int i) {
        std::vector<raft::NodeId> peers;
        for (int j = 0; j < opt_.nodes; ++j) {
            if (j != i) peers.push_back(idOf(j));
        }
        Node& n = nodes_[static_cast<std::size_t>(i)];
        n.server = std::make_unique<kv::Server>(idOf(i), peers, *n.storage, opt_.raft, rng_.next());
        ++n.incarnation;
        after(rng_.between(0, n.tickMs), Tick{i, n.incarnation});
    }

    bool linked(int a, int b) const {
        return nodes_[static_cast<std::size_t>(a)].side == nodes_[static_cast<std::size_t>(b)].side;
    }

    struct Snapshot {
        raft::Term term;
        raft::NodeId votedFor;
        raft::Role role;
        raft::Index commit;
        bool operator==(const Snapshot&) const = default;
    };
    Snapshot snapshot(int i) const {
        const raft::RaftNode& r = nodes_[static_cast<std::size_t>(i)].server->raft();
        return Snapshot{r.term(), r.votedFor(), r.role(), r.commitIndex()};
    }

    // After any input to a node: collect its output, audit it, route it.
    void afterInput(int i, const Snapshot& before) {
        kv::Server& s = *nodes_[static_cast<std::size_t>(i)].server;
        const bool transitioned = !(snapshot(i) == before);
        kv::Server::Output out = s.poll();
        checkLeader(i);
        for (const raft::CommittedEntry& ce : out.applied) checkApplied(i, ce);
        const bool crashNow = transitioned && opt_.crashes && now_ < opt_.runMs && rng_.chance(opt_.crashAfterTransition);
        // Half of these crashes happen after the node wrote its state to
        // storage but before its messages left: the state survives, the
        // messages do not.
        if (!crashNow || rng_.chance(0.5)) {
            for (raft::Message& m : out.messages) send(std::move(m));
            for (kv::ClientReply& r : out.replies) {
                const int c = static_cast<int>(r.clientId) - 1;
                if (rng_.chance(opt_.dropRate)) continue;
                after(netDelay(), ToClient{c, std::move(r)});
            }
        }
        if (crashNow) crash(i, rng_.between(1, 50));
    }

    void send(raft::Message m) {
        ++stats_.messagesSent;
        if (rng_.chance(opt_.dropRate)) {
            ++stats_.messagesDropped;
            return;
        }
        if (rng_.chance(opt_.duplicateRate)) after(netDelay(), Deliver{m});
        after(netDelay(), Deliver{std::move(m)});
    }

    void handle(const Deliver& d) {
        const int to = static_cast<int>(d.m.to) - 1;
        const int from = static_cast<int>(d.m.from) - 1;
        Node& n = nodes_[static_cast<std::size_t>(to)];
        // Partitions are checked on arrival, so messages already in flight
        // when a partition starts are lost too.
        if (!n.server || !linked(from, to)) return;
        const Snapshot before = snapshot(to);
        n.server->step(d.m);
        afterInput(to, before);
    }

    void handle(const ToNode& t) {
        Node& n = nodes_[static_cast<std::size_t>(t.node)];
        if (!n.server) return;
        const Snapshot before = snapshot(t.node);
        n.server->handleRequest(t.request);
        afterInput(t.node, before);
    }

    void handle(const Tick& t) {
        Node& n = nodes_[static_cast<std::size_t>(t.node)];
        if (!n.server || t.incarnation != n.incarnation) return;
        const Snapshot before = snapshot(t.node);
        n.server->tick();
        afterInput(t.node, before);
        after(n.tickMs, Tick{t.node, n.incarnation});
    }

    // ----------------------------------------------------------- clients

    void handle(const ClientWake& w) {
        Client& c = clients_[static_cast<std::size_t>(w.client)];
        if (w.token != c.token) return;
        if (!c.busy) {
            if (now_ < opt_.runMs) startOp(w.client);
            return;
        }
        // Timed out, or told there is no leader: try a different node.
        if (opt_.nodes > 1) {
            c.target = (c.target + 1 + static_cast<int>(rng_.between(0, static_cast<uint64_t>(opt_.nodes - 2)))) %
                       opt_.nodes;
        }
        sendRequest(w.client);
    }

    void startOp(int ci) {
        Client& c = clients_[static_cast<std::size_t>(ci)];
        ++c.seq;
        kv::Command cmd;
        cmd.clientId = c.id;
        cmd.seq = c.seq;
        cmd.key = "k" + std::to_string(rng_.between(0, static_cast<uint64_t>(opt_.keys - 1)));
        const uint64_t roll = rng_.between(0, 9);
        if (roll < 4) {
            cmd.type = kv::OpType::Get;
        } else if (roll < 7) {
            cmd.type = kv::OpType::Put;
            cmd.value = "c" + std::to_string(c.id) + "." + std::to_string(c.seq);
        } else {
            cmd.type = kv::OpType::Append;
            cmd.value = std::to_string(c.id) + "." + std::to_string(c.seq) + ";";
        }
        history_.push_back(Operation{ci + 1, cmd.type, cmd.key, cmd.value, {}, now_, kPending});
        c.op = history_.size() - 1;
        c.command = std::move(cmd);
        c.busy = true;
        note([&] { return "client " + std::to_string(ci + 1) + " invokes " + describe(history_.back()); });
        sendRequest(ci);
    }

    void sendRequest(int ci) {
        Client& c = clients_[static_cast<std::size_t>(ci)];
        ++c.token;
        if (!rng_.chance(opt_.dropRate)) after(netDelay(), ToNode{c.target, kv::ClientRequest{c.command}});
        after(opt_.clientTimeoutMs, ClientWake{ci, c.token});
    }

    void handle(const ToClient& t) {
        Client& c = clients_[static_cast<std::size_t>(t.client)];
        const kv::ClientReply& r = t.reply;
        if (!c.busy || r.seq != c.seq) return;  // late or duplicate reply
        if (r.status == kv::Status::Ok) {
            Operation& op = history_[c.op];
            op.output = r.value;
            op.complete = now_;
            c.busy = false;
            ++stats_.opsCompleted;
            note([&] { return "client " + std::to_string(t.client + 1) + " completes " + describe(op); });
            ++c.token;
            after(rng_.between(0, 20), ClientWake{t.client, c.token});
            return;
        }
        const int hinted = static_cast<int>(r.leaderHint) - 1;
        if (r.leaderHint != raft::kNoNode && hinted != c.target) {
            c.target = hinted;
            sendRequest(t.client);
        } else {
            // No leader known yet: back off a little before asking elsewhere.
            ++c.token;
            after(rng_.between(20, 50), ClientWake{t.client, c.token});
        }
    }

    // ------------------------------------------------------------ faults

    void handle(const Fault&) {
        if (now_ >= opt_.runMs) return;
        std::vector<int> choices;
        if (opt_.partitions && opt_.nodes > 1) choices.push_back(0);
        if (opt_.crashes) choices.push_back(1);
        if (choices.empty()) return;
        const int pick = choices[rng_.between(0, choices.size() - 1)];
        if (pick == 0) {
            if (partitioned_) heal();
            else partition();
        } else {
            crashSomeNode();
        }
        after(faultGap(), Fault{});
    }

    void partition() {
        partitioned_ = true;
        ++stats_.partitions;
        int leader = -1;
        for (int i = 0; i < opt_.nodes; ++i) {
            const Node& n = nodes_[static_cast<std::size_t>(i)];
            if (n.server && n.server->raft().role() == raft::Role::Leader) leader = i;
        }
        if (leader >= 0 && rng_.chance(0.5)) {
            // Cut the leader off on its own: the classic deposed-leader case.
            for (int i = 0; i < opt_.nodes; ++i) nodes_[static_cast<std::size_t>(i)].side = i == leader ? 1 : 0;
        } else {
            int ones = 0;
            do {
                ones = 0;
                for (Node& n : nodes_) ones += (n.side = static_cast<int>(rng_.between(0, 1)));
            } while (ones == 0 || ones == opt_.nodes);
        }
        std::string sides;
        for (const Node& n : nodes_) sides += static_cast<char>('0' + n.side);
        note([&] { return "partition " + sides; });
    }

    void heal() {
        partitioned_ = false;
        for (Node& n : nodes_) n.side = 0;
        note([&] { return "heal"; });
    }

    void crashSomeNode() {
        std::vector<int> alive;
        for (int i = 0; i < opt_.nodes; ++i) {
            if (nodes_[static_cast<std::size_t>(i)].server) alive.push_back(i);
        }
        if (alive.empty()) return;
        const int i = alive[rng_.between(0, alive.size() - 1)];
        // Some restarts are quick enough to land in the middle of an
        // election, which is when a forgotten vote would matter.
        crash(i, rng_.chance(0.3) ? rng_.between(1, 100) : rng_.between(100, 3000));
    }

    void crash(int i, uint64_t downMs) {
        nodes_[static_cast<std::size_t>(i)].server.reset();
        ++stats_.crashes;
        note([&] { return "crash node " + std::to_string(i + 1) + " for " + std::to_string(downMs) + " ms"; });
        after(downMs, Restart{i});
    }

    void handle(const Restart& r) {
        if (nodes_[static_cast<std::size_t>(r.node)].server) return;
        note([&] { return "restart node " + std::to_string(r.node + 1); });
        start(r.node);
    }

    void handle(const EndFaults&) {
        heal();
        for (int i = 0; i < opt_.nodes; ++i) {
            if (!nodes_[static_cast<std::size_t>(i)].server) handle(Restart{i});
        }
    }

    // ------------------------------------------------------------ checks

    void checkLeader(int i) {
        const raft::RaftNode& r = nodes_[static_cast<std::size_t>(i)].server->raft();
        stats_.maxTerm = std::max<uint64_t>(stats_.maxTerm, r.term());
        if (r.role() != raft::Role::Leader) return;
        auto [it, inserted] = leaders_.emplace(r.term(), r.id());
        if (!inserted) {
            if (it->second != r.id()) {
                fail("election safety: nodes " + std::to_string(it->second) + " and " + std::to_string(r.id()) +
                     " are both leader of term " + std::to_string(r.term()));
            }
            return;
        }
        ++stats_.leadersElected;
        note([&] { return "node " + std::to_string(r.id()) + " leads term " + std::to_string(r.term()); });
        for (std::size_t k = 0; k < committed_.size(); ++k) {
            const raft::Index idx = k + 1;
            if (r.lastIndex() < idx || !(r.entryAt(idx) == committed_[k])) {
                fail("leader completeness: node " + std::to_string(r.id()) + " leads term " +
                     std::to_string(r.term()) + " without committed entry " + std::to_string(idx));
                return;
            }
        }
    }

    void checkApplied(int i, const raft::CommittedEntry& ce) {
        if (ce.index <= committed_.size()) {
            if (!(committed_[ce.index - 1] == ce.entry)) {
                fail("state machine safety: node " + std::to_string(i + 1) + " applied a different entry at index " +
                     std::to_string(ce.index));
            }
        } else if (ce.index == committed_.size() + 1) {
            committed_.push_back(ce.entry);
        } else {
            fail("node " + std::to_string(i + 1) + " applied index " + std::to_string(ce.index) +
                 " before anyone applied " + std::to_string(committed_.size() + 1));
        }
    }

    void handle(const Audit&) {
        for (int a = 0; a < opt_.nodes; ++a) {
            for (int b = a + 1; b < opt_.nodes; ++b) checkLogMatching(a, b);
        }
        after(500, Audit{});
    }

    void checkLogMatching(int a, int b) {
        const auto& na = nodes_[static_cast<std::size_t>(a)].server;
        const auto& nb = nodes_[static_cast<std::size_t>(b)].server;
        if (!na || !nb) return;
        const raft::RaftNode& x = na->raft();
        const raft::RaftNode& y = nb->raft();
        raft::Index i = std::min(x.lastIndex(), y.lastIndex());
        while (i > 0 && x.termAt(i) != y.termAt(i)) --i;
        for (raft::Index j = i; j > 0; --j) {
            if (!(x.entryAt(j) == y.entryAt(j))) {
                fail("log matching: nodes " + std::to_string(a + 1) + " and " + std::to_string(b + 1) +
                     " agree on the term at index " + std::to_string(i) + " but differ at index " + std::to_string(j));
                return;
            }
        }
    }

    void finalChecks() {
        for (const Client& c : clients_) {
            if (c.busy) {
                fail("liveness: " + describe(history_[c.op]) + " still had no answer " +
                     std::to_string(opt_.settleMs) + " ms after faults stopped");
                return;
            }
        }
        const kv::Server& first = *nodes_[0].server;
        for (int i = 0; i < opt_.nodes; ++i) {
            const kv::Server& s = *nodes_[static_cast<std::size_t>(i)].server;
            if (s.appliedIndex() != committed_.size() || s.stateMachine().digest() != first.stateMachine().digest()) {
                fail("convergence: node " + std::to_string(i + 1) + " applied " + std::to_string(s.appliedIndex()) +
                     " of " + std::to_string(committed_.size()) + " committed entries, or its map differs");
                return;
            }
        }
        const LinearizabilityResult lin = checkLinearizable(history_);
        stats_.linearizabilityStates = lin.statesExplored;
        if (!lin.ok) fail("linearizability: " + lin.detail);
        else if (lin.gaveUp) fail("linearizability check gave up (state limit) on this history");
    }

    const Options opt_;
    util::Rng rng_;
    uint64_t now_ = 0;
    uint64_t nextSeq_ = 0;
    std::vector<Key> queue_;  // a min-heap on (time, seq) via Later
    std::vector<Event> slab_;
    std::vector<uint32_t> free_;
    std::vector<Node> nodes_;
    std::vector<Client> clients_;
    bool partitioned_ = false;

    std::vector<Operation> history_;
    std::map<raft::Term, raft::NodeId> leaders_;
    std::vector<raft::Entry> committed_;  // committed_[k] is index k + 1
    Stats stats_;
    std::string failure_;
    std::deque<std::string> trace_;
};

}  // namespace

Result simulate(const Options& options) {
    if (options.nodes < 1 || options.clients < 1 || options.keys < 1) {
        Result r;
        r.ok = false;
        r.failure = "nodes, clients and keys must be positive";
        return r;
    }
    return Simulation(options).run();
}

}  // namespace sim
