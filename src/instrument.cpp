#include "instrument.h"

#include <fstream>
#include <stdexcept>

namespace oms {

const char* to_string(DataOrigin o) { return o == DataOrigin::Historical ? "historical" : "synthetic"; }

InstrumentId InstrumentMaster::add(std::string symbol, Price tick_size, Qty lot_size, Price ref_px, DataOrigin origin) {
    if (symbol.empty()) throw std::invalid_argument("instrument symbol is empty");
    if (tick_size <= 0) throw std::invalid_argument("instrument " + symbol + ": tick size must be positive");
    if (lot_size <= 0) throw std::invalid_argument("instrument " + symbol + ": lot size must be positive");
    if (ref_px < 0) throw std::invalid_argument("instrument " + symbol + ": reference price is negative");
    if (by_symbol_.count(symbol) != 0) throw std::invalid_argument("duplicate instrument symbol " + symbol);
    if (list_.size() >= 0xFFFF'FFFEu) throw std::length_error("too many instruments");
    Instrument in;
    in.id = static_cast<InstrumentId>(list_.size() + 1);
    in.symbol = symbol;
    in.tick_size = tick_size;
    in.lot_size = lot_size;
    in.ref_px = ref_px;
    in.origin = origin;
    list_.push_back(in);
    by_symbol_.emplace(std::move(symbol), in.id);
    return in.id;
}

const Instrument& InstrumentMaster::at(InstrumentId id) const {
    if (!valid(id)) throw std::out_of_range("unknown instrument id " + std::to_string(id));
    return list_[id - 1];
}

InstrumentId InstrumentMaster::lookup(std::string_view symbol) const {
    const auto it = by_symbol_.find(std::string(symbol));
    return it == by_symbol_.end() ? kNoInstrument : it->second;
}

std::size_t InstrumentMaster::count(DataOrigin o) const {
    std::size_t n = 0;
    for (const Instrument& in : list_) n += in.origin == o ? 1 : 0;
    return n;
}

namespace {

std::int64_t parse_int_field(const std::string& s, const std::string& what, std::size_t line) {
    std::size_t used = 0;
    long long v = 0;
    try {
        v = std::stoll(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != s.size()) {
        throw std::runtime_error("instruments line " + std::to_string(line) + ": bad " + what + " '" + s + "'");
    }
    return v;
}

}  // namespace

InstrumentMaster InstrumentMaster::load_csv(const std::string& path) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("cannot open instrument file " + path);
    InstrumentMaster m;
    std::string row;
    std::size_t line = 0;
    while (std::getline(in, row)) {
        ++line;
        if (!row.empty() && row.back() == '\r') row.pop_back();
        if (line == 1 || row.empty()) continue;  // header
        std::vector<std::string> f;
        std::size_t start = 0;
        while (true) {
            const std::size_t comma = row.find(',', start);
            f.push_back(row.substr(start, comma == std::string::npos ? std::string::npos : comma - start));
            if (comma == std::string::npos) break;
            start = comma + 1;
        }
        if (f.size() != 5) throw std::runtime_error("instruments line " + std::to_string(line) + ": expected 5 fields");
        DataOrigin origin;
        if (f[4] == "historical") {
            origin = DataOrigin::Historical;
        } else if (f[4] == "synthetic") {
            origin = DataOrigin::Synthetic;
        } else {
            throw std::runtime_error("instruments line " + std::to_string(line) + ": origin must be historical or synthetic");
        }
        try {
            m.add(f[0], parse_int_field(f[1], "tick size", line), parse_int_field(f[2], "lot size", line),
                  parse_int_field(f[3], "reference price", line), origin);
        } catch (const std::invalid_argument& e) {
            throw std::runtime_error("instruments line " + std::to_string(line) + ": " + e.what());
        }
    }
    return m;
}

}  // namespace oms
