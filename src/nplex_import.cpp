#include "common.hpp"
#include "exception.hpp"
#include "journal_base.hpp"
#include "snapshot_base.hpp"
#include "serialization.hpp"
#include "utils.hpp"
#include "journal.h"
#define JSMN_STRICT 1
#define JSMN_PARENT_LINKS 1
#include "jsmn.h"
#include <cstdio>
#include <cstdlib>
#include <cctype>
#include <unistd.h>
#include <getopt.h>

#define APP_NAME "nplex_import"

// ==========================================================
// Support functions
// ==========================================================

static std::string_view trim_inplace(std::string_view str)
{
    while (!str.empty() && std::isspace(static_cast<unsigned char>(str.front())))
        str.remove_prefix(1);
    while (!str.empty() && std::isspace(static_cast<unsigned char>(str.back())))
        str.remove_suffix(1);
    return str;
}

static std::string_view unescape_text_inplace(std::string_view text)
{
    char *str = const_cast<char *>(text.data());
    std::size_t pos_read = 0;
    std::size_t pos_write = 0;

    while (pos_read < text.size())
    {
        if (text[pos_read] != '\\') {
            str[pos_write++] = text[pos_read++];
            continue;
        }

        if (++pos_read == text.size())
            throw nplex::nplex_exception("truncated escape sequence");

        switch (text[pos_read])
        {
            case '"':  str[pos_write++] = '"';  break;
            case '\\': str[pos_write++] = '\\'; break;
            case 'n':  str[pos_write++] = '\n'; break;
            case 'r':  str[pos_write++] = '\r'; break;
            case 't':  str[pos_write++] = '\t'; break;
            default: throw nplex::nplex_exception("unsupported escape sequence");
        }

        ++pos_read;
    }

    return {text.data(), pos_write};
}

/**
 * Decodes a base64-encoded string in-place.
 *
 * There is no in-place decoding support in the base64 library 
 * used, so this function implements it manually.
 * 
 * @param[in] str The input base64-encoded string.
 *
 * @return The decoded string as a std::string_view.
 * @throws nplex_exception if the input is not valid base64.
 */
static std::string_view decode_base64_inplace(std::string_view str)
{
    char *data = const_cast<char *>(str.data());
    std::size_t len = str.size();
    std::size_t w = 0;

    if (len % 4 != 0)
        throw nplex::nplex_exception("invalid base64 length");

    auto decode = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };

    for (std::size_t i = 0; i < len; i += 4)
    {
        int a = decode(data[i]);
        int b = decode(data[i + 1]);
        int c = (data[i + 2] == '=' ? 0 : decode(data[i + 2]));
        int d = (data[i + 3] == '=' ? 0 : decode(data[i + 3]));

        if (a < 0 || b < 0 || c < 0 || d < 0)
            throw nplex::nplex_exception("invalid base64 character");

        bool pad2 = (data[i + 2] == '=');
        bool pad3 = (data[i + 3] == '=');

        if ((pad2 || pad3) && i + 4 != len)
            throw nplex::nplex_exception("invalid base64 padding");

        if (pad2 && !pad3)
            throw nplex::nplex_exception("invalid base64 padding");

        uint32_t v = (uint32_t(a) << 18) |
                     (uint32_t(b) << 12) |
                     (uint32_t(c) <<  6) |
                      uint32_t(d);

        data[w++] = char(v >> 16);
        if (!pad2) data[w++] = char(v >> 8);
        if (!pad3) data[w++] = char(v);
    }

    return std::string_view(data, w);
}

/**
 * FNV-1a hash function for short strings (like JSON keys).
 * 
 * @see https://www.isthe.com/chongo/tech/comp/fnv/
 *
 * @param[in] str The input string.
 * 
 * @return The 64-bit FNV-1a hash of the input string.
 */
static constexpr std::uint64_t fnv1a(std::string_view str) noexcept
{
    std::uint64_t hash = 14695981039346656037ULL;

    for (char c : str) {
        hash ^= static_cast<std::uint8_t>(c);
        hash *= 1099511628211ULL;
    }

    return hash;
}

// ==========================================================
// Local types
// ==========================================================

enum class file_type_e : std::uint8_t { 
    SNAPSHOT, 
    JOURNAL
};

struct header_t
{
    file_type_e type = file_type_e::SNAPSHOT;
    nplex::rev_t rev = 0;
    nplex::millis_t timestamp{0};
};

/** 
 * Wrapper for a single JSON token.
 * Provides convenient access to the content and type of a JSON token.
 */
class token_t
{
  public:
    token_t(std::size_t pos, jsmntok_t &token, char *line) : 
        m_pos(static_cast<int>(pos)), m_token(token), m_line(line) {}

    int id() const noexcept { return m_pos; }
    int parent() const noexcept { return m_token.parent; }
    jsmntype_t type() const noexcept { return m_token.type; }
    std::size_t size() const noexcept { return static_cast<std::size_t>(m_token.size); }

    std::string_view content() const {
        return std::string_view(m_line + m_token.start, static_cast<std::size_t>(m_token.end - m_token.start));
    }

    std::string_view string() const
    {
        if (type() != JSMN_STRING)
            throw nplex::nplex_exception("unexpected token type");

        if (!nplex::is_utf8_text(content()))
            throw nplex::nplex_exception("invalid UTF-8 string");

        auto str = content();

        // Unescape the JSON string content in-place.
        auto unescaped_text = unescape_text_inplace(str);

        // Update the token if the unescaped text differs.
        if (str.size() != unescaped_text.size())
            m_token.end = m_token.start + static_cast<int>(unescaped_text.size());

        return unescaped_text;
    }

    std::uint64_t fnv1a() const {
        return ::fnv1a(string());
    }

    nplex::millis_t millis() const {
        return nplex::parse_millis(string());
    }

    template <typename T = std::uint64_t>
    T uint() const
    {
        static_assert(std::is_unsigned_v<T>);

        if (type() != JSMN_PRIMITIVE)
            throw nplex::nplex_exception("unexpected token type");

        auto str = content();

        if (str.empty() || !isdigit(str[0]))
            throw nplex::nplex_exception("invalid uint value");

        T value = 0;

        auto [ptr, ec] = std::from_chars(str.begin(), str.end(), value);

        if (ec != std::errc())
            throw nplex::nplex_exception("invalid uint value");

        if (ptr != str.end())
            throw nplex::nplex_exception("invalid uint value");

        return value;
    }

  private:
    int m_pos;
    jsmntok_t &m_token;
    char *m_line;
};

/** 
 * JSON wrapper for parsing and iterating over JSON tokens.
 * Provides convenient access to the current token and navigation.
 */
class json_tokens_t
{
  public:

    json_tokens_t(std::string_view line, std::span<jsmntok_t> tokens)
        : m_line(line), m_tokens(tokens), m_pos(0) {}

    std::size_t size() const { 
        return m_tokens.size();
    }

    bool empty() const {
        return m_tokens.empty();
    }

    bool has_more() const {
        return (m_pos < m_tokens.size());
    }

    token_t current() const {
        if (m_pos >= m_tokens.size()) throw std::out_of_range("json token index out of range");
        return token_t(m_pos, m_tokens[m_pos], const_cast<char*>(m_line.data()));
    }

    token_t operator[](std::size_t i) {
        if (i >= m_tokens.size()) throw std::out_of_range("json token index out of range");
        return token_t(i, m_tokens[i], const_cast<char*>(m_line.data()));
    }

    void expect(jsmntype_t type) const {
        if (current().type() != type) throw nplex::nplex_exception("unexpected token type");
    }

    void consume() {
        if (m_pos >= m_tokens.size()) throw std::out_of_range("json token index out of range");
        ++m_pos;
    }

  private:
    std::string_view m_line;          // NDJSON as string
    std::span<jsmntok_t> m_tokens;    // Tokens resulting from JSON parsing
    std::size_t m_pos = 0;            // Current position in the tokens array
};

/** 
 * Class to parse NDJSON lines into JSON tokens.
 * Handles dynamic token allocation and errors.
 */
class json_parser_t
{
  public:

    json_parser_t() { 
        m_tokens = static_cast<jsmntok_t*>(calloc(128, sizeof(jsmntok_t)));
        m_tokens_capacity = 128;
    }
    json_parser_t(const json_parser_t &) = delete;
    json_parser_t(json_parser_t &&) = delete;
    json_parser_t& operator=(const json_parser_t &) = delete;
    json_parser_t& operator=(json_parser_t &&) = delete;

    ~json_parser_t() {
        free(m_tokens);
    }

    json_tokens_t parse(std::string_view line)
    {
        if (line.empty())
            return {line, {}};

        int rc = 0;
        jsmn_parser parser;

        jsmn_init(&parser);
        rc = jsmn_parse(&parser, line.data(), line.size(), m_tokens, m_tokens_capacity);

        if (rc == JSMN_ERROR_NOMEM)
        {
            // Determine the required number of tokens
            jsmn_init(&parser);
            rc = jsmn_parse(&parser, line.data(), line.size(), nullptr, 0);

            // Increase the tokens array and retry parsing
            if (rc > 0) {
                jsmn_init(&parser);
                reserve(static_cast<std::size_t>(rc));
                rc = jsmn_parse(&parser, line.data(), line.size(), m_tokens, m_tokens_capacity);
            }
        }

        if (rc == JSMN_ERROR_INVAL) {
            fprintf(stderr, "Ofending NDJSON: '%s'\n", line.data());
            throw std::runtime_error("failed to parse JSON (INVAL)");
        }

        if (rc == JSMN_ERROR_PART)
            throw std::runtime_error("invalid NDJSON");

        if (rc <= 0) {
            fprintf(stderr, "Ofending NDJSON: '%s'\n", line.data());
            throw std::runtime_error("failed to parse JSON (UNKNOWN)");
        }

        return json_tokens_t{
            line, 
            {m_tokens, static_cast<std::size_t>(rc)}
        };
    }

  private:

    jsmntok_t *m_tokens = nullptr;
    unsigned int m_tokens_capacity = 0;

    void reserve(std::size_t new_capacity)
    {
        if (new_capacity <= static_cast<std::size_t>(m_tokens_capacity))
            return;

        new_capacity = nplex::next_pow2(new_capacity);

        jsmntok_t *new_tokens = static_cast<jsmntok_t*>(reallocarray(m_tokens, new_capacity, sizeof(jsmntok_t)));

        if (!new_tokens)
            throw std::bad_alloc();

        m_tokens = new_tokens;
        m_tokens_capacity = static_cast<unsigned int>(new_capacity);
    }
};

/** 
 * Class for reading lines from a file.
 * Handles errors and uses RAII to deal with resources.
 * Mostly boilerplate; the actual logic is really simple.
 */
class reader_t
{
  public:

    reader_t(FILE *file = nullptr) : m_fp(file) {}
    reader_t(const reader_t &) = delete;
    reader_t &operator=(const reader_t &) = delete;
    reader_t(reader_t &&other) noexcept : reader_t() { swap(other); }
    reader_t &operator=(reader_t &&other) noexcept {
        if (this != &other) {
            reset();
            swap(other);
        }
        return *this;
    }

    ~reader_t() { reset(); }

    void swap(reader_t &other) noexcept {
        std::swap(m_fp, other.m_fp);
        std::swap(m_line, other.m_line);
        std::swap(m_line_capacity, other.m_line_capacity);
        std::swap(m_num_lines, other.m_num_lines);
    }

    void reset() {
        if (m_fp && m_fp != stdin) std::fclose(m_fp);
        std::free(m_line);
        m_fp = nullptr;
        m_line = nullptr;
        m_line_capacity = 0;
        m_num_lines = 0;
    }

    bool eof() const noexcept {
        return (std::feof(m_fp) != 0);
    }

    auto next_line() {
        return m_json_parser.parse(get_line());
    }

    std::size_t line_number() const {
        return m_num_lines;
    }

  private:
    FILE *m_fp = nullptr;
    char *m_line = nullptr;
    std::size_t m_line_capacity = 0;
    std::size_t m_num_lines = 0;
    json_parser_t m_json_parser;

    std::string_view get_line()
    {
        if (!m_fp)
            throw nplex::nplex_exception("Invalid file");

        errno = 0;
        auto len = getline(&m_line, &m_line_capacity, m_fp);

        if (len == -1) {
            if (std::ferror(m_fp) || !std::feof(m_fp))
                throw nplex::nplex_exception("{}", std::strerror(errno));

            return {};
        }

        m_num_lines++;

        return trim_inplace({m_line, static_cast<std::size_t>(len)});
    }
};

/** 
 * Class for writing to a file.
 * Handles errors and uses RAII to deal with resources.
 * Mostly boilerplate; the actual logic is really simple.
 */
class writer_t
{
  public:
    FILE *fp = nullptr;

    writer_t(FILE *file = nullptr) : fp(file) {}
    writer_t(const writer_t &) = delete;
    writer_t &operator=(const writer_t &) = delete;
    writer_t(writer_t &&other) noexcept : writer_t() { swap(other); }
    writer_t &operator=(writer_t &&other) noexcept {
        if (this != &other) {
            reset();
            swap(other);
        }
        return *this;
    }

    ~writer_t() { reset(); }

    void swap(writer_t &other) noexcept {
        std::swap(fp, other.fp);
    }

    void reset() {
        if (fp && fp != stdout) std::fclose(fp);
        fp = nullptr;
    }
};

// ==========================================================
// JSON functions
// ==========================================================

static header_t parse_header(json_tokens_t &tokens)
{
    std::string_view type;
    header_t header;

    tokens.expect(JSMN_OBJECT);
    tokens.consume();

    while (tokens.has_more())
    {
        switch (tokens.current().fnv1a())
        {
            case fnv1a("type"):
                tokens.consume();
                type = tokens.current().string();
                tokens.consume();
                break;
            case fnv1a("rev"):
                tokens.consume();
                header.rev = tokens.current().uint();
                tokens.consume();
                break;
            case fnv1a("timestamp"):
                tokens.consume();
                header.timestamp = tokens.current().millis();
                tokens.consume();
                break;
            default:
                throw nplex::nplex_exception("unexpected attr '{}'", tokens.current().string());
        }
    }

    switch (::fnv1a(type))
    {
        case ::fnv1a("journal"):
            header.type = file_type_e::JOURNAL;
            break;
        case ::fnv1a("snapshot"):
            header.type = file_type_e::SNAPSHOT;
            break;
        default:
            throw nplex::nplex_exception("unexpected header type '{}'", type);
    }

    return header;
}

static decltype(nplex::update_view_t::deletes) parse_deletes(json_tokens_t &tokens)
{
    decltype(nplex::update_view_t::deletes) deletes;

    tokens.expect(JSMN_ARRAY);
    deletes.reserve(tokens.current().size());
    auto deletes_id = tokens.current().id();
    tokens.consume();

    while (tokens.has_more() && tokens.current().parent() >= deletes_id)
    {
        tokens.expect(JSMN_STRING);
        auto key = tokens.current().string();
        deletes.emplace_back(std::move(key));
        tokens.consume();
    }

    return deletes;
}

static std::pair<std::string_view, std::string_view> parse_keyval(json_tokens_t &tokens)
{
    std::string_view key;
    std::string_view value;
    std::string_view encoding = "text";

    tokens.expect(JSMN_OBJECT);
    auto keyval_id = tokens.current().id();
    tokens.consume();

    while (tokens.has_more() && tokens.current().parent() >= keyval_id)
    {
        switch (tokens.current().fnv1a())
        {
            case fnv1a("key"):
                tokens.consume();
                key = tokens.current().string();
                tokens.consume();
                break;
            case fnv1a("value"):
                tokens.consume();
                value = tokens.current().content();
                tokens.consume();
                break;
            case fnv1a("encoding"):
                tokens.consume();
                encoding = tokens.current().string();
                tokens.consume();
                break;
            default:
                throw nplex::nplex_exception("unexpected attr '{}'", tokens.current().string());
        }
    }

    if (key.empty())
        throw nplex::nplex_exception("missing attr 'key'");

    switch (fnv1a(encoding))
    {
        case fnv1a("text"):
            if (!nplex::is_utf8_text(value))
                throw nplex::nplex_exception("invalid UTF-8 string");
            value = unescape_text_inplace(value);
            break;
        case fnv1a("base64"):
            value = decode_base64_inplace(value);
            break;
        default:
            throw nplex::nplex_exception("unsupported encoding '{}'", encoding);
    }

    return {key, value};
}

static decltype(nplex::update_view_t::upserts) parse_upserts(json_tokens_t &tokens)
{
    decltype(nplex::update_view_t::upserts) upserts;

    tokens.expect(JSMN_ARRAY);
    upserts.reserve(tokens.current().size());
    auto upserts_id = tokens.current().id();
    tokens.consume();

    while (tokens.has_more() && tokens.current().parent() >= upserts_id)
    {
        auto keyval = parse_keyval(tokens);
        upserts.emplace_back(std::move(keyval));
    }

    return upserts;
}

static nplex::update_view_t parse_update(json_tokens_t &tokens)
{
    nplex::update_view_t update;

    tokens.expect(JSMN_OBJECT);
    tokens.consume();

    while (tokens.has_more())
    {
        switch (tokens.current().fnv1a())
        {
            case fnv1a("rev"):
                tokens.consume();
                update.rev = tokens.current().uint();
                tokens.consume();
                break;
            case fnv1a("username"):
                tokens.consume();
                update.username = tokens.current().string();
                tokens.consume();
                break;
            case fnv1a("timestamp"):
                tokens.consume();
                update.timestamp = tokens.current().millis();
                tokens.consume();
                break;
            case fnv1a("tx_type"):
                tokens.consume();
                update.tx_type = tokens.current().uint<std::uint32_t>();
                tokens.consume();
                break;
            case fnv1a("upserts"):
                tokens.consume();
                update.upserts = parse_upserts(tokens);
                break;
            case fnv1a("deletes"):
                tokens.consume();
                update.deletes = parse_deletes(tokens);
                break;
            default:
                throw nplex::nplex_exception("unexpected attr '{}'", tokens.current().string());
        }
    }

    if (update.rev == 0 || update.username.empty())
        throw nplex::nplex_exception("invalid update");

    return update;
}

// ==========================================================
// Import functions
// ==========================================================

static void import_journal(reader_t &reader, FILE *ouput)
{
    nplex::write_journal_header(ouput);

    while (!reader.eof())
    {
        auto tokens = reader.next_line();

        if (tokens.empty())
            continue;

        while (tokens.has_more())
        {
            auto upd = parse_update(tokens);
            auto buf = nplex::serialize_update(upd);
            auto entry = ldb_entry_t{
                .seqnum = upd.rev,
                .data_len = static_cast<std::uint32_t>(buf.size()),
                .data = buf.data()
            };

            nplex::write_journal_record(ouput, entry);
        }
    }
}

static void import_snapshot(reader_t &reader, FILE *output, const header_t &header)
{
    nplex::snapshot_builder_t builder;

    while (!reader.eof())
    {
        auto tokens = reader.next_line();

        if (tokens.empty())
            continue;

        while (tokens.has_more())
        {
            auto upd = parse_update(tokens);
            builder.append(upd);
        }
    }

    auto buf = builder.finish(header.rev, header.timestamp);
    auto data = std::string_view(reinterpret_cast<const char *>(buf.data()), buf.size());

    nplex::write_snapshot(header.rev, header.timestamp, data, output);
}

static int do_import(FILE *input, FILE *output)
{
    reader_t reader(input);

    try
    {
        auto tokens = reader.next_line();
        auto header = parse_header(tokens);

        switch (header.type)
        {
            case file_type_e::JOURNAL:
                import_journal(reader, output);
                break;
            case file_type_e::SNAPSHOT:
                import_snapshot(reader, output, header);
                break;
        }
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "Error at line %zu: %s\n", reader.line_number(), e.what());
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}

// ==========================================================
// CLI
// ==========================================================

static void version()
{
    fprintf(stdout,
        APP_NAME " " PROJECT_VERSION "\n"
        "schemas = [0x%08x, 0x%08x]\n"
        "Copyright (c) 2026 Gerard Torrent.\n"
        "License MIT: MIT License <https://opensource.org/licenses/MIT>.\n",
        SCHEMA1_HASH, SCHEMA2_HASH);
}

static void print_help()
{
    fprintf(stdout,
        "%s - import an Nplex snapshot or journal file in NDJSON format.\n"
        "\n"
        "Usage:\n"
        "  %s [-h] [-V] [-o OUTPUT] [INPUT]\n"
        "\n"
        "Arguments:\n"
        "  INPUT                Journal or snapshot file in NDJSON format (default: stdin).\n"
        "\n"
        "Options:\n"
        "  -h, --help           Show this help message and exit.\n"
        "  -V, --version        Show version information and exit.\n"
        "  -o, --output OUTPUT  Write output to FILE instead of stdout.\n"
        "\n"
        "Output format:\n"
        "  Nplex binary format.\n"
        "\n"
        "Exit status:\n"
        "  0  Success.\n"
        "  1  Error.\n"
        "\n"
        "Nplex home page: <" PROJECT_URL ">.\n",
        APP_NAME, APP_NAME
    );
}

int main(int argc, char *argv[])
{
    FILE *input = stdin;
    FILE *output = stdout;
    int opt = 0;

    static struct option long_opts[] = {
        {"help",    no_argument,       0, 'h'},
        {"version", no_argument,       0, 'V'},
        {"output",  required_argument, 0, 'o'},
        {0, 0, 0, 0}
    };

    while ((opt = getopt_long(argc, argv, "hVo:", long_opts, nullptr)) != -1)
    {
        switch (opt)
        {
            case 'h':
                print_help();
                return EXIT_SUCCESS;
            case 'V':
                version();
                return EXIT_SUCCESS;
            case 'o':
                if (output != stdout) {
                    fprintf(stderr, "Error: Option -o/--output can only be specified once\n");
                    return EXIT_FAILURE;
                }
                output = fopen(optarg, "w");
                if (!output) {
                    fprintf(stderr, "Error: Unable to open output file\n");
                    return EXIT_FAILURE;
                }
                break;
            default:
                print_help();
                return EXIT_FAILURE;
        }
    }

    int remaining_args = argc - optind;

    if (remaining_args > 1) {
        fprintf(stderr, "Error: Too many arguments\n");
        return EXIT_FAILURE;
    }

    if (remaining_args == 0 && isatty(STDIN_FILENO)) {
        fprintf(stderr, "Error: No input file specified\n");
        return EXIT_FAILURE;
    }

    if (remaining_args == 1)
    {
        input = fopen(argv[optind], "r");

        if (!input) {
            fprintf(stderr, "Error: Unable to open input file\n");
            return EXIT_FAILURE;
        }
    }

    return do_import(input, output);
}
