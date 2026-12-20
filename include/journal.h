#pragma once

// Append-only order event journal (Phase 3). Everything that changes the OMS is written
// here *before* it happens, so a restarted process can rebuild the OMS exactly by replaying
// the file through the same OMS calls in the same order:
//
//   NewOrder  {id, ts, intent}   written after the OMS assigns the id, before the gateway send
//   Cancel    {id}               written before the request goes out
//   Replace   {id, qty, px}      written before the request goes out
//   Report    {wire ExecReport}  written before the OMS applies it (STATUS answers included)
//   Uncertain {}                 the link dropped: every live order became UNCERTAIN
//
// File layout: a 16-byte header {"MOJ1", u32 version, u64 session_key}, then records
// {u32 payload_len, u8 type, payload, u32 crc32(type + payload)}. A crash leaves at most one
// torn record, at the end. replay() stops at the first record that is short or fails its CRC
// and reports where; the constructor cuts the file there before writing more, so new records
// never follow garbage.
//
// How records reach the file (upgrade Phase 9): the file is preallocated in chunks
// (posix_fallocate, 1 MiB then doubling) and mapped MAP_SHARED; append() copies the record
// into the mapping, with no system call. Until Phase 9 it was one write() per record, which
// profiling showed to be ~1 us of every journaled order (docs/PERFORMANCE.md). A shared file
// mapping *is* the page cache, so a record is there the moment the copy finishes, exactly as
// after write(). While the file is open it is longer than its records: the rest is zeros, which
// replay() and the constructor do not count as torn. The destructor cuts the file to its records.
//
// Durability policy (FsyncPolicy):
//   None   (default) the record is in the kernel page cache when append returns: it survives
//          the *process* crashing or being killed (tested: a forked child that dies without
//          destructors), but not a power loss or kernel crash. Measured (bench_recovery, WSL2
//          ext4): see docs/PERFORMANCE.md. On /mnt/c (the Windows drive through 9p) the old
//          write() cost ~0.5 ms: keep journals on a Linux filesystem.
//   Always msync(MS_SYNC) of the record's pages after every record: survives power loss too, at
//          the cost of a disk flush on the trading path: p50 ~2.5 ms, p99 ~4.5-5.3 ms on this
//          machine's virtual disk.
// A real system would batch (group commit) or replicate; neither is done here.
//
// Write-ahead means the journal may record an order that never reached the exchange (the
// process died between the journal write and the send). Replay then shows it PENDING_NEW;
// reconciliation asks the exchange, which answers NOT_RECEIVED, and it becomes REJECTED.
// The opposite order (send, then journal) could lose an order that did reach the exchange.

#include "oms.h"
#include "types.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace oms {

enum class FsyncPolicy : std::uint8_t { None, Always };

enum class JournalRec : std::uint8_t { NewOrder = 1, Cancel = 2, Replace = 3, Report = 4, Uncertain = 5 };

std::uint32_t crc32(const void* data, std::size_t n, std::uint32_t seed = 0);

struct JournalStats {
    std::uint64_t records = 0;
    std::uint64_t bytes   = 0;
    std::uint64_t syncs   = 0;
};

class OrderJournal {
public:
    // Opens (creating if needed) for appending. An existing file must carry the same
    // session_key; a torn tail is cut off first. Throws std::system_error / runtime_error.
    OrderJournal(const std::string& path, std::uint64_t session_key, FsyncPolicy policy = FsyncPolicy::None);
    ~OrderJournal();
    OrderJournal(const OrderJournal&) = delete;
    OrderJournal& operator=(const OrderJournal&) = delete;

    void new_order(const Order& o, const OrderIntent& intent, TimestampNs ts);
    void cancel(OrderId id);
    void replace(OrderId id, Qty new_qty, Price new_px);
    void report(const ExecReport& r);
    void uncertain();

    const JournalStats& stats() const { return stats_; }
    std::size_t truncated_bytes() const { return truncated_; }  // cut from the tail on open

private:
    void append(JournalRec type, const void* payload, std::size_t n);
    void map_at_least(std::size_t bytes);  // grow the file and the mapping (off the steady state)

    int                        fd_ = -1;
    FsyncPolicy                policy_;
    unsigned char*             base_ = nullptr;  // the mapping
    std::size_t                mapped_ = 0;      // its size = the file's size while open
    std::size_t                end_ = 0;         // offset just past the last record
    std::vector<unsigned char> wire_;
    JournalStats               stats_;
    std::size_t                truncated_ = 0;
};

struct ReplayResult {
    bool          ok = false;          // header valid and every complete record applied cleanly
    std::string   error;               // why not ok
    std::uint64_t session_key = 0;
    std::uint64_t records = 0;
    std::uint64_t new_orders = 0;
    std::uint64_t reports = 0;
    std::size_t   good_bytes = 0;      // offset just past the last good record
    std::size_t   torn_bytes = 0;      // bytes after it (a torn or corrupt tail)
    ExecId        max_exec_id = 0;     // the resume point for the order session
};

// Rebuilds `oms` (which must be fresh) from the journal at `path`. A missing file is ok with
// zero records. Same file -> same OMS, every time.
ReplayResult replay_journal(const std::string& path, OMS& oms);

}  // namespace oms
