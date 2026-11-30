// src/net/wire.cpp

#include "net/wire.hpp"

#include "util/codec.hpp"

namespace net {

namespace {

constexpr uint8_t kRequestVote = 1;
constexpr uint8_t kRequestVoteReply = 2;
constexpr uint8_t kAppendEntries = 3;
constexpr uint8_t kAppendEntriesReply = 4;

}  // namespace

std::string frame(FrameType type, std::string_view payload) {
    util::Writer w;
    w.u32(static_cast<uint32_t>(payload.size() + 1));
    w.u8(static_cast<uint8_t>(type));
    std::string out = w.take();
    out.append(payload);
    return out;
}

bool takeFrames(std::string& buffer, std::vector<Frame>& out) {
    std::size_t pos = 0;
    while (buffer.size() - pos >= 4) {
        util::Reader r(std::string_view(buffer).substr(pos, 4));
        const uint32_t len = r.u32();
        if (len == 0 || len > kMaxFrame) return false;
        if (buffer.size() - pos - 4 < len) break;
        const uint8_t type = static_cast<uint8_t>(buffer[pos + 4]);
        if (type < 1 || type > 3) return false;
        out.push_back(Frame{static_cast<FrameType>(type), buffer.substr(pos + 5, len - 1)});
        pos += 4 + len;
    }
    buffer.erase(0, pos);
    return true;
}

std::string encodeMessage(const raft::Message& m) {
    util::Writer w;
    w.u32(m.from);
    w.u32(m.to);
    w.u64(m.term);
    std::visit(
        [&](const auto& p) {
            using T = std::decay_t<decltype(p)>;
            if constexpr (std::is_same_v<T, raft::RequestVote>) {
                w.u8(kRequestVote);
                w.u64(p.lastLogIndex);
                w.u64(p.lastLogTerm);
            } else if constexpr (std::is_same_v<T, raft::RequestVoteReply>) {
                w.u8(kRequestVoteReply);
                w.u8(p.granted ? 1 : 0);
            } else if constexpr (std::is_same_v<T, raft::AppendEntries>) {
                w.u8(kAppendEntries);
                w.u64(p.prevLogIndex);
                w.u64(p.prevLogTerm);
                w.u64(p.leaderCommit);
                w.u32(static_cast<uint32_t>(p.entries.size()));
                for (const raft::Entry& e : p.entries) {
                    w.u64(e.term);
                    w.str(e.data);
                }
            } else {
                w.u8(kAppendEntriesReply);
                w.u8(p.success ? 1 : 0);
                w.u64(p.matchIndex);
                w.u64(p.conflictIndex);
                w.u64(p.conflictTerm);
            }
        },
        m.payload);
    return w.take();
}

std::optional<raft::Message> decodeMessage(std::string_view bytes) {
    util::Reader r(bytes);
    raft::Message m;
    m.from = r.u32();
    m.to = r.u32();
    m.term = r.u64();
    switch (r.u8()) {
        case kRequestVote: {
            raft::RequestVote p;
            p.lastLogIndex = r.u64();
            p.lastLogTerm = r.u64();
            m.payload = p;
            break;
        }
        case kRequestVoteReply: m.payload = raft::RequestVoteReply{r.u8() == 1}; break;
        case kAppendEntries: {
            raft::AppendEntries p;
            p.prevLogIndex = r.u64();
            p.prevLogTerm = r.u64();
            p.leaderCommit = r.u64();
            const uint32_t n = r.u32();
            // Each entry takes at least 12 bytes, so a corrupt count cannot
            // make us reserve more than the frame could hold.
            if (!r.ok() || n > bytes.size() / 12) return std::nullopt;
            p.entries.reserve(n);
            for (uint32_t i = 0; i < n && r.ok(); ++i) {
                raft::Entry e;
                e.term = r.u64();
                e.data = r.str();
                p.entries.push_back(std::move(e));
            }
            m.payload = std::move(p);
            break;
        }
        case kAppendEntriesReply: {
            raft::AppendEntriesReply p;
            p.success = r.u8() == 1;
            p.matchIndex = r.u64();
            p.conflictIndex = r.u64();
            p.conflictTerm = r.u64();
            m.payload = p;
            break;
        }
        default: return std::nullopt;
    }
    if (!r.ok() || !r.atEnd()) return std::nullopt;
    return m;
}

std::string encodeReply(const kv::ClientReply& rep) {
    util::Writer w;
    w.u64(rep.clientId);
    w.u64(rep.seq);
    w.u8(static_cast<uint8_t>(rep.status));
    w.str(rep.value);
    w.u32(rep.leaderHint);
    return w.take();
}

std::optional<kv::ClientReply> decodeReply(std::string_view bytes) {
    util::Reader r(bytes);
    kv::ClientReply rep;
    rep.clientId = r.u64();
    rep.seq = r.u64();
    const uint8_t status = r.u8();
    rep.value = r.str();
    rep.leaderHint = r.u32();
    if (!r.ok() || !r.atEnd() || status > 1) return std::nullopt;
    rep.status = static_cast<kv::Status>(status);
    return rep;
}

}  // namespace net
