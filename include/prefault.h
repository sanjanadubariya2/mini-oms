#pragma once

// Pre-faulting reserved memory.
//
// vector::reserve gives a vector address space, not resident memory: the kernel maps a page
// on the first *write* to it, and that page fault (~2 us measured on WSL2) lands on whatever
// hot-path operation first touches the page. prefault() reserves the capacity and writes one
// byte per page, so every page is mapped before trading starts.
//
// The writes go through a volatile pointer on purpose. Zero-filling the elements instead
// (resize then clear) proved unreliable: fresh pages already read as zero, so the zeroing can
// be optimised away (likely cause; the effect is measured, the mechanism not confirmed), which
// leaves the pages unmapped. Measured on this
// project: resize()/clear() left one page fault per 46 OrderBook slots; this does not.
//
// Writing raw bytes into the vector's unused capacity is fine for this purpose: it is
// storage the allocator handed out, no object lives there yet, and the next push_back/
// emplace_back constructs over it.

#include <cstddef>
#include <vector>

namespace oms {

template <typename T, typename A>
void prefault(std::vector<T, A>& v, std::size_t n) {
    v.reserve(n);
    constexpr std::size_t kPage = 4096;
    volatile unsigned char* p = reinterpret_cast<volatile unsigned char*>(v.data());
    const std::size_t bytes = v.capacity() * sizeof(T);
    for (std::size_t i = v.size() * sizeof(T); i < bytes; i += kPage) p[i] = 0;
    if (bytes > 0) p[bytes - 1] = 0;
}

}  // namespace oms
