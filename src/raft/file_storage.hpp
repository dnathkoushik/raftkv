// src/raft/file_storage.hpp
//
// Storage on local disk, in one directory:
//
//   hardstate  term and vote, rewritten whole: written to hardstate.tmp,
//              fsynced, renamed over the old file, directory fsynced. A
//              crash leaves either the old or the new state, never a mix.
//   log        an append-only sequence of records, each
//                [u32 payload length][u32 CRC-32 of payload][payload]
//              where the payload is an entry (index, term, data) or a
//              truncation marker (drop entries from this index on).
//
// Appends and truncations are written immediately but only made durable by
// sync(), which the server calls before it sends any message or reply that
// depends on them; a batch of appends then costs one fdatasync.
//
// On open, the log is replayed. Only records written after the last
// completed sync() can be damaged by a crash, and nothing that depends on
// them was ever sent, so recovery stops at the first record that is short
// or fails its CRC and cuts the file there. The log is never compacted, and
// the entries are held in memory twice (here and in RaftNode).

#pragma once

#include "raft/storage.hpp"

#include <string>

namespace raft {

class FileStorage final : public Storage {
public:
    // Creates the directory if needed and recovers whatever is in it.
    explicit FileStorage(std::string dir);
    ~FileStorage() override;
    FileStorage(const FileStorage&) = delete;
    FileStorage& operator=(const FileStorage&) = delete;

    PersistedState load() const override { return state_; }
    void saveHardState(const HardState& hs) override;
    void append(Index firstIndex, std::span<const Entry> entries) override;
    void truncateFrom(Index fromIndex) override;
    void sync() override;

    // Bytes cut off the log tail during recovery (0 after a clean shutdown).
    std::size_t recoveredTornBytes() const { return tornBytes_; }

private:
    void writeRecord(const std::string& payload);
    void recover();

    std::string dir_;
    int logFd_ = -1;
    bool dirty_ = false;
    std::size_t tornBytes_ = 0;
    PersistedState state_;
};

}  // namespace raft
