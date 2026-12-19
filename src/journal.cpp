#include "journal.h"

#include "order_protocol.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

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
void put(std::vector<unsigned char>& b, const T& v) {
    const auto* p = reinterpret_cast<const unsigned char*>(&v);
    b.insert(b.end(), p, p + sizeof v);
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

void write_all(int fd, const unsigned char* p, std::size_t n) {
    while (n > 0) {
        const ssize_t w = ::write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            throw std::system_error(errno, std::generic_category(), "journal write");
        }
        p += w;
        n -= static_cast<std::size_t>(w);
    }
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
        truncated_ = d.size() - keep;
    }
    fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "open " + path);
    if (keep == 0) {
        if (::ftruncate(fd_, 0) != 0) throw std::system_error(errno, std::generic_category(), "ftruncate");
        std::vector<unsigned char> h(kMagic, kMagic + 4);
        put(h, kVersion);
        put(h, session_key);
        write_all(fd_, h.data(), h.size());
    } else {
        if (truncated_ > 0 && ::ftruncate(fd_, static_cast<off_t>(keep)) != 0) {
            throw std::system_error(errno, std::generic_category(), "ftruncate");
        }
        if (::lseek(fd_, static_cast<off_t>(keep), SEEK_SET) < 0) throw std::system_error(errno, std::generic_category(), "lseek");
    }
    if (policy_ == FsyncPolicy::Always) ::fdatasync(fd_);
    buf_.reserve(256);
    wire_.reserve(128);
}

OrderJournal::~OrderJournal() {
    if (fd_ >= 0) ::close(fd_);
}

void OrderJournal::append(JournalRec type, const void* payload, std::size_t n) {
    buf_.clear();
    put(buf_, static_cast<std::uint32_t>(n));
    buf_.push_back(static_cast<unsigned char>(type));
    const auto* p = static_cast<const unsigned char*>(payload);
    buf_.insert(buf_.end(), p, p + n);
    put(buf_, crc32(buf_.data() + 4, 1 + n));
    write_all(fd_, buf_.data(), buf_.size());  // one record, one write
    if (policy_ == FsyncPolicy::Always) {
        if (::fdatasync(fd_) != 0) throw std::system_error(errno, std::generic_category(), "fdatasync");
        ++stats_.syncs;
    }
    ++stats_.records;
    stats_.bytes += buf_.size();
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
    res.torn_bytes = d.size() - res.good_bytes;
    res.ok = clean;
    return res;
}

}  // namespace oms
