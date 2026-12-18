#include "check.h"
#include "csv_loader.h"
#include "types.h"

#include <filesystem>
#include <fstream>
#include <string>

namespace {

std::string write_temp_csv(const std::string& name, const std::string& body) {
    const auto path = std::filesystem::temp_directory_path() / name;
    std::ofstream(path) << body;
    return path.string();
}

void test_parse_price() {
    using oms::parse_price;
    CHECK(parse_price("2450.05") == 245005);
    CHECK(parse_price("2450.5") == 245050);
    CHECK(parse_price("2450") == 245000);
    CHECK(parse_price("0.05") == 5);
    CHECK(parse_price(".05") == 5);
    CHECK(parse_price(" 2450.05\r") == 245005);
    CHECK(parse_price("2450.054") == 245005);           // rounds down
    CHECK(parse_price("2450.055") == 245006);           // rounds half-up
    CHECK(parse_price("2450.050048828125") == 245005);  // float noise from data vendors
    CHECK(parse_price("-1.25") == -125);
    CHECK_THROWS(parse_price(""));
    CHECK_THROWS(parse_price("abc"));
    CHECK_THROWS(parse_price("12.3x"));
    CHECK_THROWS(parse_price("--5"));
    CHECK_THROWS(parse_price("1.2.3"));
}

void test_format_price() {
    CHECK(oms::format_price(245005) == "2450.05");
    CHECK(oms::format_price(5) == "0.05");
    CHECK(oms::format_price(-125) == "-1.25");
    CHECK(oms::format_price(0) == "0.00");
}

void test_load_and_convert() {
    const std::string path = write_temp_csv("mini_oms_ok.csv",
        "ts_ns,datetime,open,high,low,close,volume\n"
        "1000,2026-01-01 09:15:00,100.00,101.00,99.50,100.50,1200\n"
        "2000,2026-01-01 09:16:00,100.50,100.80,100.10,100.20,800\r\n"
        "\n");
    const auto bars = oms::load_bars_csv(path);
    CHECK(bars.size() == 2);
    CHECK(bars[0].close == 10050);
    CHECK(bars[1].volume == 800);

    const auto ticks = oms::bars_to_ticks(bars, 5);
    CHECK(ticks.size() == 2);
    CHECK(ticks[0].seq == 1 && ticks[1].seq == 2);
    CHECK(ticks[0].bid == 10045 && ticks[0].ask == 10055 && ticks[0].last == 10050);
    CHECK(ticks[1].ts_ns == 2000);
}

void test_rejects_bad_files() {
    CHECK_THROWS(oms::load_bars_csv("/definitely/not/here.csv"));
    CHECK_THROWS(oms::load_bars_csv(write_temp_csv("mini_oms_noheader.csv",
        "1000,x,1,1,1,1,1\n")));
    CHECK_THROWS(oms::load_bars_csv(write_temp_csv("mini_oms_cols.csv",
        "ts_ns,datetime,open,high,low,close,volume\n1000,x,1,1,1,1\n")));
    CHECK_THROWS(oms::load_bars_csv(write_temp_csv("mini_oms_ohlc.csv",
        "ts_ns,datetime,open,high,low,close,volume\n1000,x,100,99,98,100,1\n")));  // open > high
    CHECK_THROWS(oms::load_bars_csv(write_temp_csv("mini_oms_order.csv",
        "ts_ns,datetime,open,high,low,close,volume\n"
        "2000,x,1,1,1,1,1\n1000,x,1,1,1,1,1\n")));  // time goes backwards
    CHECK_THROWS(oms::bars_to_ticks({oms::Bar{0, 5, 5, 5, 5, 1}}, 5));  // bid would be 0
}

}  // namespace

int main() {
    test_parse_price();
    test_format_price();
    test_load_and_convert();
    test_rejects_bad_files();
    return check_summary("csv_loader");
}
