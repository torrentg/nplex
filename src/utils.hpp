#pragma once

#include "common.hpp"
#include <flatbuffers/flatbuffers.h>

namespace nplex {

/**
 * Comparator for std::shared_ptr<T> that allows transparent comparisons.
 * Supports comparisons between std::shared_ptr<T> and T*.
 * 
 * #tparam T Type of the object pointed to by the shared pointer.
 */
template<typename T>
struct shared_ptr_compare
{
    static_assert(std::is_object_v<T>, "T must be an object type.");
    using is_transparent = std::true_type;

    // std::shared_ptr<T> vs std::shared_ptr<T>
    bool operator()(const std::shared_ptr<T> &lhs, const std::shared_ptr<T> &rhs) const noexcept {
        return lhs < rhs;
    }

    // std::shared_ptr<T> vs T*
    bool operator()(const std::shared_ptr<T> &lhs, const T *rhs) const noexcept {
        return lhs.get() < rhs;
    }
    bool operator()(const T *lhs, const std::shared_ptr<T> &rhs) const noexcept {
        return lhs < rhs.get();
    }
};

/**
 * Casts a string_view containing FlatBuffers data to a pointer of type T.
 * Verifies the buffer before casting.
 * 
 * @tparam T Type of the FlatBuffers root object.
 * @param[in] data String view containing the FlatBuffers data.
 * 
 * @return Pointer to the root object of type T.
 * @exception std::runtime_error If the buffer is invalid.
 */
template<typename T>
static const T * cast_to(std::string_view data)
{
    auto verifier = fb::Verifier(reinterpret_cast<const std::uint8_t *>(data.data()), data.size());

    if (!verifier.VerifyBuffer<T>(nullptr))
        throw std::runtime_error("invalid data");

    return fb::GetRoot<T>(data.data());
}

template<typename T>
static const T * cast_to(const void *data, std::size_t size) {
    return cast_to<T>(std::string_view{reinterpret_cast<const char *>(data), size});
}

/**
 * Timer utility class to measure elapsed time.
 */
class timer_t
{
  public:
    using clock_t = std::chrono::steady_clock;

    timer_t() : m_start(clock_t::now()) {}

    void reset() noexcept {
        m_start = clock_t::now();
    }

    template<typename Duration = std::chrono::milliseconds>
    auto elapsed() const noexcept {
        return std::chrono::duration_cast<Duration>(clock_t::now() - m_start).count();
    }

  private:
    clock_t::time_point m_start;
};

/**
 * Convert bytes to a human readable string (ex. 13.34MB)
 * 
 * @param[in] bytes Number of bytes to convert.
 * 
 * @return Human readable string representation of the byte count.
 */
std::string bytes_to_string(std::size_t bytes);

/**
 * Estimate the number of bytes an update will take when serialized.
 * 
 * @param[in] update Update to estimate.
 * 
 * @return Estimated number of bytes.
 */
std::size_t estimate_bytes(const update_t &update);

/**
 * Same as ntohl but receiving a pointer to uint32_t instead of a uint32_t.
 * 
 * @param[in] ptr Pointer to uint32_t in network byte order.
 * 
 * @return Value in host byte order.
 */
std::uint32_t ntohl_ptr(const char *ptr);

/**
 * Check if a key is valid.
 * 
 * A valid key:
 * - must not be empty, 
 * - must not start with a space,
 * - must not end with a space,
 * - must not contain "//",
 * - must not contain '\0' in the middle, 
 * - must not contain control characters,
 * - and must be valid UTF-8.
 * 
 * @param[in] key Key to check.
 * 
 * @return true or false.
 */
bool is_valid_key(std::string_view key);
inline bool is_valid_key(const char *key) { return (key && is_valid_key(std::string_view{key})); }
inline bool is_valid_key(const key_t &key) { return is_valid_key(key.view()); }

/**
 * Convert milliseconds since epoch to ISO 8601 format (e.g. "2024-06-30T12:34:56.789Z").
 * 
 * @param[in] ms_since_epoch Milliseconds since epoch.
 * 
 * @return ISO 8601 formatted string.
 */
std::string to_iso8601(millis_t ms_since_epoch);

/**
 * Parse a string representing a UTC datetime in ISO 8601 format to milliseconds since epoch.
 * 
 * Supported formats: 
 *   - "YYYY-MM-DDThh:mm:ss.mmmZ"
 *   - "YYYY-MM-DDThh:mm:ss.mmm"
 *   - "YYYY-MM-DDThh:mm:ssZ"
 *   - "YYYY-MM-DDThh:mm:ss"
 *   - "YYYY-MM-DDThh:mmZ"
 *   - "YYYY-MM-DDThh:mm"
 *   - "YYYY-MM-DD"
 * 
 * @param[in] str String representing the datetime.
 * 
 * @return Milliseconds since epoch.
 * @exception nplex_exception Invalid ISO 8601 datetime.
 */
millis_t parse_millis(std::string_view str);

/**
 * Get the current UTC time in milliseconds since epoch.
 * 
 * @return Current UTC time in milliseconds since epoch.
 */
inline millis_t now() {
    return duration_cast<millis_t>(std::chrono::system_clock::now().time_since_epoch());
}

/**
 * Calculate CRC32 checksum.
 * 
 * @param[in] buf Pointer to the buffer.
 * @param[in] len Length of the buffer.
 * @param[in] crc0 Initial CRC value.
 * 
 * @return Calculated CRC32 checksum.
 */
std::uint32_t crc32(const char* buf, std::size_t len, std::uint32_t crc0 = 0);

/**
 * Calculate the next power of 2 greater than or equal to the given number.
 * 
 * @see https://graphics.stanford.edu/~seander/bithacks.html#RoundUpPowerOf2
 * 
 * @param[in] n Input number.
 * 
 * @return Next power of 2 greater than or equal to n.
 * @exception nplex_exception If the result would overflow std::size_t.
 */
std::size_t next_pow2(std::size_t n);

/**
 * Serialize an ACL mode to a string.
 * 
 * The return string is in the format "crud" where each character is 
 * 'c', 'r', 'u' or 'd' if the corresponding permission is present, 
 * or '-' if not.
 * 
 * Example: crud 0b1101 (create, read and delete permissions) will be serialized as "cr-d".
 * 
 * @param[in] crud ACL mode.
 * 
 * @return Serialized ACL mode.
 */
std::string crud_to_string(std::uint8_t crud);

/**
 * Parse a string to an ACL mode.
 * 
 * The input string must be in the format "crud" where each character is 
 * 'c', 'r', 'u' or 'd' if the corresponding permission is present, 
 * or '-' if not.
 * 
 * Example: string "cr-d" will be parsed as mode 0b1101 (create, read and delete permissions).
 * 
 * @param[in] str String to parse.
 * 
 * @return Parsed ACL mode.
 * 
 * @exception std::invalid_argument If the input string is not in the correct format.
 */
std::uint8_t parse_crud(std::string_view str);

/** 
 * Parse a log level from its string representation.
 * 
 * @param[in] str String representation of the log level.
 * 
 * @return Parsed log level.
 */
log_level_e parse_log_level(std::string_view str);

/**
 * Convert a log level to its string representation.
 * 
 * @param[in] level Log level to convert.
 * 
 * @return String representation of the log level.
 */
std::string to_string(log_level_e level);

/**
 * Resolve a pattern string by replacing placeholders.
 * Supported placeholders:
 * - All strftime() format specifiers are supported.
 * - %q: Start revision number.
 * - %Q: End revision number.
 * 
 * @param[in] pattern Pattern string containing placeholders.
 * @param[in] rev_range Revision range to use for replacement.
 * 
 * @return Resolved string.
 * @exception nplex_exception If the pattern cannot be resolved correctly.
 */
std::string resolve_pattern(const std::string &pattern, std::pair<rev_t, rev_t> rev_range);
std::string resolve_pattern(const std::string &pattern, rev_t rev);

/**
 * Check if the given string is a valid UTF-8 text.
 * Control characters other than '\n', '\t' and '\r' are not allowed.
 * 
 * @param[in] str String to check.
 * 
 * @return True if the string is a valid UTF-8 text, false otherwise.
 */
bool is_utf8_text(std::string_view str);

} // namespace nplex
