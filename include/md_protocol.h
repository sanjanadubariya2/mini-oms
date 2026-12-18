#pragma once

// Market-data wire format, Exchange -> Feed Handler over UDP.
// One message per datagram, fixed size, copied in and out with memcpy.
//
// Byte order is the host's (little-endian on x86 and ARM, so both ends agree
// here). A real exchange spec fixes the byte order explicitly.

#include "types.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <type_traits>

namespace oms {

constexpr std::uint16_t kMdMagic   = 0x4D4F;  // "OM": rejects stray datagrams
constexpr std::uint8_t  kMdVersion = 1;

enum class MdType : std::uint8_t {
    Tick         = 1,
    EndOfSession = 2,  // tick.seq = last sequence number published; other fields unused
};

#pragma pack(push, 1)
struct MdPacket {
    std::uint16_t magic   = kMdMagic;
    std::uint8_t  version = kMdVersion;
    MdType        type    = MdType::Tick;
    Tick          tick{};
};
#pragma pack(pop)

static_assert(std::is_trivially_copyable_v<MdPacket>);
static_assert(sizeof(MdPacket) == 48, "wire size changed: rebuild exchange and mini_oms together");

inline MdPacket make_tick_packet(const Tick& t) {
    MdPacket p;
    p.type = MdType::Tick;
    p.tick = t;
    return p;
}

inline MdPacket make_end_packet(SeqNum last_seq) {
    MdPacket p;
    p.type = MdType::EndOfSession;
    p.tick.seq = last_seq;
    return p;
}

// Returns the packet if `len` bytes at `data` are a well-formed MdPacket:
// exact size, right magic and version, known type. nullopt otherwise.
inline std::optional<MdPacket> decode_md(const void* data, std::size_t len) {
    if (len != sizeof(MdPacket)) return std::nullopt;
    MdPacket p;
    std::memcpy(&p, data, sizeof p);
    if (p.magic != kMdMagic || p.version != kMdVersion) return std::nullopt;
    if (p.type != MdType::Tick && p.type != MdType::EndOfSession) return std::nullopt;
    return p;
}

}  // namespace oms
