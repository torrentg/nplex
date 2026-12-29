#include <doctest.h>
#include "exception.hpp"
#include "utils.hpp"
#include "user.hpp"
#include <limits>

using namespace std;
using namespace nplex;

TEST_CASE("is_valid_key")
{
    // Non valid keys
    CHECK(!is_valid_key(""));                               // Empty string
    CHECK(!is_valid_key(" "));                              // Spaces only
    CHECK(!is_valid_key(" heading_spc"));                   // Leading space
    CHECK(!is_valid_key("trailing_spc "));                  // Trailing space
    CHECK(!is_valid_key("path//key"));                      // Double slash case
    CHECK(!is_valid_key(std::string_view("key\0abc", 7)));  // \0 in the midle
    CHECK(!is_valid_key("key\tabc"));                       // With control character
    CHECK(!is_valid_key("\xC3\x28"));                       // No valid UTF-8 sequence

    // Valid keys
    CHECK(is_valid_key("key"));                             // Simple key
    CHECK(is_valid_key("key space"));                       // Contains space
    CHECK(is_valid_key("key/subkey"));                      // Contains slash
    CHECK(is_valid_key("/path/key"));                       // Initial slash
    CHECK(is_valid_key("/path/subpath/"));                  // Ending slash
    CHECK(is_valid_key("key123"));                          // Alphanumeric key
    CHECK(is_valid_key("key_123"));                         // Contains underscore
    CHECK(is_valid_key("key-123"));                         // Contains dash
    CHECK(is_valid_key("key.with.dot"));                    // Contains dot
    CHECK(is_valid_key("key/with/multiple/segments"));      // Multiple segments
    CHECK(is_valid_key("123"));                             // Only numbers
    CHECK(is_valid_key("abc123_xyz-456"));                  // Mixed characters
    CHECK(is_valid_key("漢字Ελληνικά"));                     // UTF-8 characters
}

TEST_CASE("to_iso8601")
{
    using ms = std::chrono::milliseconds;

    // Unix epoch
    CHECK(to_iso8601(ms{0}) == "1970-01-01T00:00:00.000Z");

    // Known timestamp: 2024-03-15T11:34:56.789Z (UTC)
    // Precomputed: date -ud "2024-03-15T11:34:56Z" +%s -> 1710502496
    CHECK(to_iso8601(ms{1710502496789}) == "2024-03-15T11:34:56.789Z");

    // Milliseconds are zero
    CHECK(to_iso8601(ms{1710502496000}) == "2024-03-15T11:34:56.000Z");

    // End of a day / start of next
    // 1970-01-01T23:59:59.999Z -> 86399999 ms
    CHECK(to_iso8601(ms{86399999}) == "1970-01-01T23:59:59.999Z");
    CHECK(to_iso8601(ms{86400000}) == "1970-01-02T00:00:00.000Z");

    // Negative timestamps before the Unix epoch
    CHECK(to_iso8601(ms{-1}) == "1969-12-31T23:59:59.999Z");
    CHECK(to_iso8601(ms{-1000}) == "1969-12-31T23:59:59.000Z");
}

TEST_CASE("crc32")
{
    const char data[] = "The quick brown fox jumps over the lazy dog";
    const std::uint32_t expected_crc = 0x22620404; // precomputed using https://crccalc.com/
    std::uint32_t crc = 0;

    // Single call
    crc = crc32(data, sizeof(data) - 1);
    CHECK(crc == expected_crc);

    // Incremental calculation
    crc = crc32(&data[0], 10);
    crc = crc32(&data[0] + 10, sizeof(data) - 1 - 10, crc);
    CHECK(crc == expected_crc);
}

TEST_CASE("crud_to_string")
{
    CHECK(crud_to_string(0) == "----");
    CHECK(crud_to_string(CRUD_CREATE) == "c---");
    CHECK(crud_to_string(CRUD_READ) == "-r--");
    CHECK(crud_to_string(CRUD_UPDATE) == "--u-");
    CHECK(crud_to_string(CRUD_DELETE) == "---d");
    CHECK(crud_to_string(CRUD_CREATE | CRUD_READ | CRUD_UPDATE | CRUD_DELETE) == "crud");
    CHECK(crud_to_string(CRUD_CREATE | CRUD_READ) == "cr--");
    CHECK(crud_to_string(CRUD_UPDATE | CRUD_DELETE) == "--ud");
}

TEST_CASE("parse_crud")
{
    // parse_crud: round-trip with crud_to_string
    for (std::uint8_t v = 0; v < 16; v++)
        CHECK(parse_crud(crud_to_string(v)) == v);

    // parse_crud: invalid inputs throw
    CHECK_THROWS(parse_crud(""));
    CHECK_THROWS(parse_crud("cru"));
    CHECK_THROWS(parse_crud("crudd"));
    CHECK_THROWS(parse_crud("xrud"));
    CHECK_THROWS(parse_crud("crux"));
}

TEST_CASE("next_pow2")
{
    CHECK(next_pow2(0) == 1);
    CHECK(next_pow2(1) == 1);
    CHECK(next_pow2(2) == 2);
    CHECK(next_pow2(3) == 4);
    CHECK(next_pow2(4) == 4);
    CHECK(next_pow2(5) == 8);
    CHECK(next_pow2(15) == 16);
    CHECK(next_pow2(16) == 16);
    CHECK(next_pow2(17) == 32);
    CHECK(next_pow2(31) == 32);
    CHECK(next_pow2(32) == 32);
    CHECK(next_pow2(33) == 64);
    CHECK(next_pow2(63) == 64);
    CHECK(next_pow2(64) == 64);
    CHECK(next_pow2(65) == 128);
    CHECK(next_pow2(127) == 128);
    CHECK(next_pow2(128) == 128);
    CHECK(next_pow2(129) == 256);
    CHECK(next_pow2(255) == 256);
    CHECK(next_pow2(256) == 256);
    CHECK(next_pow2(257) == 512);
    CHECK(next_pow2(511) == 512);
    CHECK(next_pow2(512) == 512);
    CHECK(next_pow2(513) == 1024);
    CHECK(next_pow2(1023) == 1024);
    CHECK(next_pow2(1024) == 1024);
    CHECK(next_pow2(1025) == 2048);
    CHECK(next_pow2(std::size_t{1} << 62) == std::size_t{1} << 62);
    CHECK(next_pow2(std::size_t{1} << 63) == std::size_t{1} << 63);
    CHECK_THROWS_AS(next_pow2((std::size_t{1} << 63) + 1), nplex_exception);
    CHECK_THROWS_AS(next_pow2(std::numeric_limits<std::size_t>::max()), nplex_exception);
}

TEST_CASE("parse_millis")
{
    std::string str = "2021-09-29T06:03:26.000Z";
    auto millis = parse_millis(str);
    CHECK(millis.count() == 1632895406L*1000);

    CHECK(parse_millis("1970-01-01T00:00:00.000Z").count() == 0);

    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31.329" )) == "2019-08-20T20:07:31.329Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31.329Z")) == "2019-08-20T20:07:31.329Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31.1"   )) == "2019-08-20T20:07:31.001Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31.1Z"  )) == "2019-08-20T20:07:31.001Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31"     )) == "2019-08-20T20:07:31.000Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07:31Z"    )) == "2019-08-20T20:07:31.000Z");
    CHECK(to_iso8601(parse_millis("2019-08-20T20:07"        )) == "2019-08-20T20:07:00.000Z");
    CHECK(to_iso8601(parse_millis("2019-08-20"              )) == "2019-08-20T00:00:00.000Z");

    CHECK_THROWS(parse_millis(""));                             // Empty string
    CHECK_THROWS(parse_millis(" "));                            // Invalid format
    CHECK_THROWS(parse_millis("a"));                            // Invalid format
    CHECK_THROWS(parse_millis("12345"));                        // Invalid format
    CHECK_THROWS(parse_millis("01/01/2020"));                   // DD/MM/YYYY instead of YYYY-MM-DD
    CHECK_THROWS(parse_millis("01/01/2020 10:23:52"));          // DD/MM/YYYY instead of YYYY-MM-DD
    CHECK_THROWS(parse_millis("01-01-2020T10:23:52"));          // DD-MM-YYYY instead of YYYY-MM-DD
    CHECK_THROWS(parse_millis("2020-13-01T10:23:52.010Z"));     // 13-th month
    CHECK_THROWS(parse_millis("2020-10-32T10:23:52.010Z"));     // 32-th day of month
    CHECK_THROWS(parse_millis("2019-02-29T10:23:52.010Z"));     // 29-feb + no leap year
    CHECK_THROWS(parse_millis("2020-02-29T25:23:52.010Z"));     // Invalid hour
    CHECK_THROWS(parse_millis("2020-02-22T21:73:52.010Z"));     // Invalid minute
    CHECK_THROWS(parse_millis("2020-02-22T21:23:72.010Z"));     // Invalid second
    CHECK_THROWS(parse_millis("2020-02-22T21:23:52.1001Z"));    // Invalid millis
    CHECK_THROWS(parse_millis("2020-02-22T21:23:52.1001C"));    // Invalid timezone
    CHECK_THROWS(parse_millis("+2020-01-01"));                  // Invalid leading plus
    CHECK_THROWS(parse_millis("-2020-01-01"));                  // Invalid leading minus
}

TEST_CASE("is_utf8_text")
{
    CHECK(is_utf8_text("Hello, world!"));               // ASCII characters are allowed
    CHECK(is_utf8_text("こんにちは世界"));                // Non ascii characters are allowed
    CHECK(is_utf8_text("Hello\nWorld\t!"));             // '\n', '\t' are allowed control characters

    CHECK(!is_utf8_text(std::string("\x01", 1)));       // Control character not allowed
    CHECK(!is_utf8_text(std::string("a\0b", 3)));       // Embedded NUL is not allowed
    CHECK(!is_utf8_text(std::string("\x7F", 1)));       // Control character not allowed
    CHECK(!is_utf8_text(std::string("\xC3\x28", 2)));   // No valid UTF-8 sequence
}
