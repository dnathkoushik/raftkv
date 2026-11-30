// src/raft/file_storage.cpp

#include "raft/file_storage.hpp"

#include "util/codec.hpp"
#include "util/crc32.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <system_error>

namespace raft {

namespace {

constexpr uint8_t kEntryRecord = 1;
constexpr uint8_t kTruncateRecord = 2;

[[noreturn]] void fail(const std::string& what) { throw std::system_error(errno, std::generic_category(), what); }

void writeAll(int fd, const std::string& bytes, const std::string& what) {
    std::size_t done = 0;
    while (done < bytes.size()) {
        const ssize_t n = ::write(fd, bytes.data() + done, bytes.size() - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            fail(what);
        }
        done += static_cast<std::size_t>(n);
    }
}

std::string readFile(const std::string& path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) return {};
        fail("open " + path);
    }
    std::string out;
    char buf[1 << 16];
    while (true) {
        const ssize_t n = ::read(fd, buf, sizeof buf);
        if (n < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            fail("read " + path);
        }
        if (n == 0) break;
        out.append(buf, static_cast<std::size_t>(n));
    }
    ::close(fd);
    return out;
}

void fsyncDir(const std::string& dir) {
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) fail("open " + dir);
    if (::fsync(fd) != 0) {
        ::close(fd);
        fail("fsync " + dir);
    }
    ::close(fd);
}

}  // namespace

FileStorage::FileStorage(std::string dir) : dir_(std::move(dir)) {
    if (::mkdir(dir_.c_str(), 0755) != 0 && errno != EEXIST) fail("mkdir " + dir_);
    recover();
    logFd_ = ::open((dir_ + "/log").c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (logFd_ < 0) fail("open " + dir_ + "/log");
}

FileStorage::~FileStorage() {
    if (logFd_ >= 0) {
        if (dirty_) ::fdatasync(logFd_);
        ::close(logFd_);
    }
}

void FileStorage::recover() {
    // Hard state.
    const std::string hs = readFile(dir_ + "/hardstate");
    if (!hs.empty()) {
        util::Reader r(hs);
        const uint32_t crc = r.u32();
        const std::string body = r.str();
        util::Reader b(body);
        const Term term = b.u64();
        const NodeId vote = b.u32();
        if (!r.ok() || !r.atEnd() || !b.ok() || !b.atEnd() || util::crc32(body) != crc) {
            // Written via rename, so it is never torn; damage here is real.
            throw std::runtime_error(dir_ + "/hardstate is corrupt");
        }
        state_.hardState = HardState{term, vote};
    }

    // Log.
    const std::string path = dir_ + "/log";
    const std::string log = readFile(path);
    std::size_t pos = 0;
    while (log.size() - pos >= 8) {
        util::Reader h(std::string_view(log).substr(pos, 8));
        const uint32_t len = h.u32();
        const uint32_t crc = h.u32();
        if (log.size() - pos - 8 < len) break;
        const std::string_view payload = std::string_view(log).substr(pos + 8, len);
        if (util::crc32(payload) != crc) break;
        util::Reader r(payload);
        const uint8_t kind = r.u8();
        if (kind == kEntryRecord) {
            const Index index = r.u64();
            Entry e;
            e.term = r.u64();
            e.data = r.str();
            if (!r.ok() || !r.atEnd() || index != state_.log.size() + 1) break;
            state_.log.push_back(std::move(e));
        } else if (kind == kTruncateRecord) {
            const Index from = r.u64();
            if (!r.ok() || !r.atEnd() || from == 0) break;
            if (from <= state_.log.size()) state_.log.resize(from - 1);
        } else {
            break;
        }
        pos += 8 + len;
    }
    if (pos < log.size()) {
        tornBytes_ = log.size() - pos;
        if (::truncate(path.c_str(), static_cast<off_t>(pos)) != 0) fail("truncate " + path);
    }
}

void FileStorage::saveHardState(const HardState& hs) {
    util::Writer body;
    body.u64(hs.term);
    body.u32(hs.votedFor);
    const std::string b = body.take();
    util::Writer file;
    file.u32(util::crc32(b));
    file.str(b);

    const std::string tmp = dir_ + "/hardstate.tmp";
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) fail("open " + tmp);
    writeAll(fd, file.take(), "write " + tmp);
    if (::fsync(fd) != 0) fail("fsync " + tmp);
    ::close(fd);
    if (::rename(tmp.c_str(), (dir_ + "/hardstate").c_str()) != 0) fail("rename " + tmp);
    fsyncDir(dir_);
    state_.hardState = hs;
}

void FileStorage::writeRecord(const std::string& payload) {
    util::Writer w;
    w.u32(static_cast<uint32_t>(payload.size()));
    w.u32(util::crc32(payload));
    std::string rec = w.take();
    rec += payload;
    writeAll(logFd_, rec, "append " + dir_ + "/log");
    dirty_ = true;
}

void FileStorage::append(Index firstIndex, std::span<const Entry> entries) {
    RAFT_INVARIANT(firstIndex == state_.log.size() + 1, "storage append must be contiguous");
    Index index = firstIndex;
    for (const Entry& e : entries) {
        util::Writer w;
        w.u8(kEntryRecord);
        w.u64(index++);
        w.u64(e.term);
        w.str(e.data);
        writeRecord(w.take());
        state_.log.push_back(e);
    }
}

void FileStorage::truncateFrom(Index fromIndex) {
    RAFT_INVARIANT(fromIndex >= 1, "cannot truncate the sentinel");
    if (fromIndex > state_.log.size()) return;
    util::Writer w;
    w.u8(kTruncateRecord);
    w.u64(fromIndex);
    writeRecord(w.take());
    state_.log.resize(fromIndex - 1);
}

void FileStorage::sync() {
    if (!dirty_) return;
    if (::fdatasync(logFd_) != 0) fail("fdatasync " + dir_ + "/log");
    dirty_ = false;
}

}  // namespace raft
