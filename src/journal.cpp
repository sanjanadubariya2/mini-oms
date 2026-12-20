#include "journal.h"

#include "order_protocol.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <system_error>

namespace oms {

namespace {

constexpr char          kMagic[4] = {'M', 'O', 'J', '1'};
constexpr std::uint32_t kVersion = 1;
constexpr std::size_t   kHeader = 16;
constexpr std::size_t   kMaxPayload = 1 << 12;
constexpr std::size_t   kChunk = 1 << 20;  // first file size; doubles when full

const std::array<std::uint32_t, 256>& crc_table() {
    static const std::array<std::uint32_t, 256> t = [] {
        std::array<std::uint32_t, 256> x{};
        for (std::uint32_t i = 0; i < 256; ++i) {
            std::uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c & 1u) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            x[i] = c;
        }
        return x;
    }();
    return t;
}

template <typename T>
T get(const unsigned char* p) {
    T v;
    std::memcpy(&v, p, sizeof v);
    return v;
}

#pragma pack(push, 1)
struct NewOrderRec {
    OrderId     id;
    TimestampNs ts;
    std::uint8_t side, type, tif;
    Qty         qty;
    Price       limit_px;
};
struct ReplaceRec {
    OrderId id;
    Qty     qty;
    Price   px;
};
#pragma pack(pop)

[[noreturn]] void fail(const char* what) { throw std::system_error(errno, std::generic_category(), what); }

// Past the last good record, a file that was open when its writer died holds the zeros of its
// preallocated chunk. They are not torn data: count a tail only up to its last non-zero byte.
std::size_t torn_tail(const std::vector<unsigned char>& d, std::size_t good) {
    std::size_t end = d.size();
    while (end > good && d[end - 1] == 0) --end;
    return end - good;
}

std::vector<unsigned char> read_file(const std::string& path, bool& exists) {
    std::ifstream in(path, std::ios::binary);
    exists = static_cast<bool>(in);
    if (!exists) return {};
    return std::vector<unsigned char>(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

// Walks the records; calls f(type, payload, len) for each good one. Returns the end of the last good one.
template <typename F>
std::size_t scan(const std::vector<unsigned char>& d, F&& f) {
    std::size_t off = kHeader;
    while (off + 5 <= d.size()) {
        const auto len = get<std::uint32_t>(&d[off]);
        if (len > kMaxPayload || off + 4 + 1 + len + 4 > d.size()) break;
        const unsigned char* body = &d[off + 4];  // type byte + payload
        if (crc32(body, 1 + len) != get<std::uint32_t>(body + 1 + len)) break;
        if (!f(static_cast<JournalRec>(body[0]), body + 1, static_cast<std::size_t>(len))) break;
        off += 4 + 1 + len + 4;
    }
    return off;
}

}  // namespace

std::uint32_t crc32(const void* data, std::size_t n, std::uint32_t seed) {
    const auto& t = crc_table();
    std::uint32_t c = ~seed;
    const auto* p = static_cast<const unsigned char*>(data);
    for (std::size_t i = 0; i < n; ++i) c = t[(c ^ p[i]) & 0xFFu] ^ (c >> 8);
    return ~c;
}

// ---------------------------------------------------------------- writer

OrderJournal::OrderJournal(const std::string& path, std::uint64_t session_key, FsyncPolicy policy)
    : policy_(policy) {
    bool exists = false;
    const std::vector<unsigned char> d = read_file(path, exists);
    std::size_t keep = 0;
    if (exists && !d.empty()) {
        if (d.size() < kHeader || std::memcmp(d.data(), kMagic, 4) != 0) throw std::runtime_error(path + ": not a journal");
        if (get<std::uint64_t>(&d[8]) != session_key) throw std::runtime_error(path + ": journal of another session");
        keep = scan(d, [](JournalRec, const unsigned char*, std::size_t) { return true; });
        truncated_ = torn_tail(d, keep);
    }
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "open " + path);
    // Cut to the good records (dropping a torn tail and any old zero padding); the growth below
    // then extends the file with zeros.
    if (::ftruncate(fd_, static_cast<off_t>(keep)) != 0) fail("ftruncate");
    map_at_least(std::max(keep, kHeader));
    if (keep == 0) {
        std::memcpy(base_, kMagic, 4);
        std::memcpy(base_ + 4, &kVersion, 4);
        std::memcpy(base_ + 8, &session_key, 8);
        keep = kHeader;
    }
    end_ = keep;
    if (policy_ == FsyncPolicy::Always && ::msync(base_, kHeader, MS_SYNC) != 0) fail("msync");
    wire_.reserve(128);
}

OrderJournal::~OrderJournal() {
    if (base_) ::munmap(base_, mapped_);
    if (fd_ >= 0) {
        // Drop the zero padding; failure only leaves zeros that replay ignores.
        if (::ftruncate(fd_, static_cast<off_t>(end_)) == 0 && policy_ == FsyncPolicy::Always) ::fdatasync(fd_);
        ::close(fd_);
    }
}

// Grows the file with its blocks really allocated (posix_fallocate: a full disk is an error
// here, not a SIGBUS on a later copy), maps it, and rewrites one byte of every newly mapped
// page with its own value, so the steady-state copies do not take first-write page faults.
// (Rewriting, not zeroing: on a reopened file those pages hold the records being kept.)
void OrderJournal::map_at_least(std::size_t bytes) {
    std::size_t size = mapped_ ? mapped_ : kChunk;
    while (size < bytes) size *= 2;
    if (size == mapped_) return;
    if (const int e = ::posix_fallocate(fd_, 0, static_cast<off_t>(size)); e != 0) {
        errno = e;
        fail("posix_fallocate");
    }
    void* p = base_ ? ::mremap(base_, mapped_, size, MREMAP_MAYMOVE)
                    : ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (p == MAP_FAILED) fail(base_ ? "mremap" : "mmap");
    base_ = static_cast<unsigned char*>(p);
    const auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    for (std::size_t off = (mapped_ + page - 1) / page * page; off < size; off += page) {
        volatile unsigned char* byte = base_ + off;
        *byte = *byte;  // the write fault happens now
    }
    mapped_ = size;
}

void OrderJournal::append(JournalRec type, const void* payload, std::size_t n) {
    const std::size_t rec = 4 + 1 + n + 4;
    if (end_ + rec > mapped_) map_at_least(end_ + rec);  // once per chunk (1 MiB, then doubling)
    unsigned char* d = base_ + end_;
    const auto len = static_cast<std::uint32_t>(n);
    std::memcpy(d, &len, 4);
    d[4] = static_cast<unsigned char>(type);
    if (n) std::memcpy(d + 5, payload, n);
    const std::uint32_t crc = crc32(d + 4, 1 + n);
    std::memcpy(d + 5 + n, &crc, 4);  // the CRC last: a record torn before here fails its check
    if (policy_ == FsyncPolicy::Always) {
        const auto page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
        const std::size_t from = end_ / page * page;
        if (::msync(base_ + from, end_ + rec - from, MS_SYNC) != 0) fail("msync");
        ++stats_.syncs;
    }
    end_ += rec;
    ++stats_.records;
    stats_.bytes += rec;
}

void OrderJournal::new_order(const Order& o, const OrderIntent& intent, TimestampNs ts) {
    const NewOrderRec r{o.id, ts, static_cast<std::uint8_t>(intent.side), static_cast<std::uint8_t>(intent.type),
                        static_cast<std::uint8_t>(intent.tif), intent.qty, intent.limit_px};
    append(JournalRec::NewOrder, &r, sizeof r);
}

void OrderJournal::cancel(OrderId id) { append(JournalRec::Cancel, &id, sizeof id); }

void OrderJournal::replace(OrderId id, Qty new_qty, Price new_px) {
    const ReplaceRec r{id, new_qty, new_px};
    append(JournalRec::Replace, &r, sizeof r);
}

void OrderJournal::report(const ExecReport& r) {
    wire_.clear();  // reserved in the constructor: no allocation here
    append_report(r, wire_);
    append(JournalRec::Report, wire_.data(), wire_.size());
}

void OrderJournal::uncertain() { append(JournalRec::Uncertain, nullptr, 0); }

// ---------------------------------------------------------------- replay

ReplayResult replay_journal(const std::string& path, OMS& oms) {
    ReplayResult res;
    bool exists = false;
    const std::vector<unsigned char> d = read_file(path, exists);
    if (!exists || d.empty()) {
        res.ok = true;
        return res;
    }
    if (d.size() < kHeader || std::memcmp(d.data(), kMagic, 4) != 0 || get<std::uint32_t>(&d[4]) != kVersion) {
        res.error = "bad journal header";
        return res;
    }
    res.session_key = get<std::uint64_t>(&d[8]);
    StreamDecoder dec;
    bool clean = true;
    res.good_bytes = scan(d, [&](JournalRec type, const unsigned char* p, std::size_t n) {
      try {
        switch (type) {
            case JournalRec::NewOrder: {
                if (n != sizeof(NewOrderRec)) return clean = false;
                const auto r = get<NewOrderRec>(p);
                OrderIntent in;
                in.side = static_cast<Side>(r.side);
                in.type = static_cast<OrderType>(r.type);
                in.tif = static_cast<TimeInForce>(r.tif);
                in.qty = r.qty;
                in.limit_px = r.limit_px;
                if (oms.on_new_order(in, r.ts).id != r.id) {  // ids are assigned in order: must agree
                    res.error = "order id mismatch on replay";
                    return clean = false;
                }
                ++res.new_orders;
                break;
            }
            case JournalRec::Cancel:
                if (n != sizeof(OrderId)) return clean = false;
                oms.request_cancel(get<OrderId>(p));
                break;
            case JournalRec::Replace: {
                if (n != sizeof(ReplaceRec)) return clean = false;
                const auto r = get<ReplaceRec>(p);
                oms.request_replace(r.id, r.qty, r.px);
                break;
            }
            case JournalRec::Report: {
                dec.feed(p, n);
                const auto m = dec.next();
                if (!m) return clean = false;
                const ExecReport r = decode_exec_report(*m);
                oms.on_exec_report(r);
                if (r.type != ExecType::Status && r.exec_id > res.max_exec_id) res.max_exec_id = r.exec_id;
                ++res.reports;
                break;
            }
            case JournalRec::Uncertain:
                oms.mark_all_uncertain();
                break;
            default:
                res.error = "unknown record type";
                return clean = false;
        }
      } catch (const std::exception& e) {
        res.error = e.what();
        return clean = false;
      }
        ++res.records;
        return true;
    });
    res.torn_bytes = torn_tail(d, res.good_bytes);
    res.ok = clean;
    return res;
}

}  // namespace oms
