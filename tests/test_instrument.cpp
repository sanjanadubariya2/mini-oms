// Instrument master (upgrade Phase 6).
#include "check.h"
#include "instrument.h"

#include <cstdio>
#include <fstream>
#include <string>

using namespace oms;

namespace {

void test_dense_ids_and_lookup() {
    InstrumentMaster m;
    CHECK(m.add("RELIANCE", 5, 1, 1'300'00, DataOrigin::Historical) == 1);
    CHECK(m.add("SYN0001", 5, 1, 500'00, DataOrigin::Synthetic) == 2);
    CHECK(m.add("SYN0002", 10, 25, 900'00, DataOrigin::Synthetic) == 3);
    CHECK(m.size() == 3);
    CHECK(m.lookup("SYN0002") == 3);
    CHECK(m.lookup("TCS") == kNoInstrument);
    CHECK(m.at(3).lot_size == 25 && m.at(3).tick_size == 10);
    CHECK(m.count(DataOrigin::Historical) == 1 && m.count(DataOrigin::Synthetic) == 2);
    CHECK(std::string(to_string(m.at(1).origin)) == "historical");
}

void test_invalid_ids() {
    InstrumentMaster m;
    m.add("A", 5, 1, 0, DataOrigin::Synthetic);
    CHECK(!m.valid(kNoInstrument));
    CHECK(m.valid(1));
    CHECK(!m.valid(2));
    CHECK(!m.valid(0xFFFF'FFFFu));
    CHECK(m.find(0) == nullptr && m.find(2) == nullptr && m.find(1) != nullptr);
    CHECK_THROWS(m.at(0));
    CHECK_THROWS(m.at(7));
}

void test_bad_definitions_refused() {
    InstrumentMaster m;
    m.add("A", 5, 1, 0, DataOrigin::Synthetic);
    CHECK_THROWS(m.add("A", 5, 1, 0, DataOrigin::Synthetic));  // duplicate symbol
    CHECK_THROWS(m.add("", 5, 1, 0, DataOrigin::Synthetic));
    CHECK_THROWS(m.add("B", 0, 1, 0, DataOrigin::Synthetic));
    CHECK_THROWS(m.add("B", 5, 0, 0, DataOrigin::Synthetic));
    CHECK_THROWS(m.add("B", 5, 1, -1, DataOrigin::Synthetic));
    CHECK(m.size() == 1);  // nothing half-added
}

std::string write_temp(const std::string& name, const std::string& body) {
    const std::string path = "/tmp/mini_oms_" + name;
    std::ofstream(path) << body;
    return path;
}

void test_csv() {
    const std::string ok = write_temp("instr_ok.csv",
                                      "symbol,tick_paise,lot,ref_px_paise,origin\r\nRELIANCE,5,1,130000,historical\nSYN0001,5,1,50000,synthetic\n");
    const InstrumentMaster m = InstrumentMaster::load_csv(ok);
    CHECK(m.size() == 2 && m.lookup("SYN0001") == 2 && m.at(1).origin == DataOrigin::Historical);
    CHECK_THROWS(InstrumentMaster::load_csv(write_temp("instr_bad1.csv", "h\nA,5,1,100\n")));          // 4 fields
    CHECK_THROWS(InstrumentMaster::load_csv(write_temp("instr_bad2.csv", "h\nA,five,1,100,synthetic\n")));
    CHECK_THROWS(InstrumentMaster::load_csv(write_temp("instr_bad3.csv", "h\nA,5,1,100,real\n")));
    CHECK_THROWS(InstrumentMaster::load_csv(write_temp("instr_bad4.csv", "h\nA,5,1,100,synthetic\nA,5,1,100,synthetic\n")));
    CHECK_THROWS(InstrumentMaster::load_csv("/nonexistent/instruments.csv"));
}

}  // namespace

int main() {
    test_dense_ids_and_lookup();
    test_invalid_ids();
    test_bad_definitions_refused();
    test_csv();
    return check_summary("instrument");
}
