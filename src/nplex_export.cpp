#include "common.hpp"
#include "exception.hpp"
#include "journal_base.hpp"
#include "snapshot_base.hpp"
#include "schema.hpp"
#include "utils.hpp"
#include "base64.hpp"
#include "journal.h"
#include <utility>
#include <cstdio>
#include <cinttypes>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <getopt.h>

#define APP_NAME "nplex_export"

namespace msgs = nplex::msgs;

// ==========================================================
// Support functions
// ==========================================================

/**
 * Reader class that wraps a FILE pointer.
 * 
 * Problem:
 *   Uses the magic bytes to identify the file type.
 *   Input file can be stdin that does not support seeking (backtracking is not possible).
 *   To solve this we use the fopencookie() that provides a custom read function.
 */
class reader_t
{
  public:

    reader_t(FILE *fp) { init(fp); }
    reader_t(const reader_t &) = delete;
    reader_t &operator=(const reader_t &) = delete;
    reader_t(reader_t &&other) noexcept = delete;
    reader_t &operator=(reader_t &&other) = delete;
    ~reader_t() { close(); }

    FILE * file() { return m_file; }
    std::string_view magic_bytes() const { return {reinterpret_cast<const char *>(m_magic_bytes), sizeof(m_magic_bytes)}; }

  private:
    FILE *m_fp = nullptr;
    FILE *m_file = nullptr;
    char m_magic_bytes[8] = {0};
    size_t m_pos = 0;

    void init(FILE *fp)
    {
        cookie_io_functions_t io = {
            .read = reader_t::read,
            .write = nullptr,
            .seek = nullptr,
            .close = nullptr
        };

        if (ferror(fp))
            throw nplex::nplex_exception("File error: {}", strerror(errno));

        if (fread(m_magic_bytes, 1, sizeof(m_magic_bytes), fp) != sizeof(m_magic_bytes))
        {
            if (ferror(fp))
                throw nplex::nplex_exception("{}", strerror(errno));

            throw nplex::nplex_exception("incomplete file header");
        }

        m_fp = fp;
        m_pos = 0;
        m_file = fopencookie(this, "rb", io);

        if (!m_file)
            throw nplex::nplex_exception("{}", strerror(errno));
    }

    void close()
    {
        if (m_file) fclose(m_file);
        if (m_fp && m_fp != stdin) fclose(m_fp);
    }

    static ssize_t read(void *cookie, char *buf, size_t size)
    {
        reader_t *obj = static_cast<reader_t *>(cookie);

        if (obj->m_pos < sizeof(obj->m_magic_bytes))
        {
            std::size_t n = 0;
            n = sizeof(obj->m_magic_bytes) - obj->m_pos;
            if (n > size)
                n = size;

            memcpy(buf, obj->m_magic_bytes + obj->m_pos, n);
            obj->m_pos += n;
            return static_cast<ssize_t>(n);
        }

        size_t n = fread(buf, 1, size, obj->m_fp);
        return ((n == 0 && ferror(obj->m_fp)) ? -1 : static_cast<ssize_t>(n));
    }
};

/**
 * Mimics std::scope_exit included in C++23.
 */
template<typename F>
class scope_exit
{
  public:
    explicit scope_exit(F f) : func_(std::move(f)) {}

    scope_exit(const scope_exit&) = delete;
    scope_exit& operator=(const scope_exit&) = delete;

    ~scope_exit() noexcept { if (active_) func_(); }

    void release() noexcept { active_ = false; }

  private:
    F func_;
    bool active_ = true;
};

template<typename F>
scope_exit(F) -> scope_exit<F>;

// ==========================================================
// JSON functions
// ==========================================================

template<typename T>
static void json_append_number(T value, std::string &out)
{
    static_assert(std::is_integral_v<T>);
    out += std::to_string(value);
}

static void json_append_text(std::string_view text, std::string &out)
{
    out.push_back('"');
    out += text;
    out.push_back('"');
}

static void json_append_escaped_text(std::string_view text, std::string &out)
{
    out.push_back('"');

    const char *p = text.data();
    const char *end = p + text.size();
    const char *start = p;

    // text is a valid UTF8 string without control characters except for '\n', '\r', '\t'
    // No need to escape with Unicode sequences like \uXXXX

    while (p < end)
    {
        auto c = static_cast<unsigned char>(*p);

        if (c >= 0x20 && c != '"' && c != '\\') {
            ++p;
            continue;
        }

        if (p > start)
            out.append(start, p);

        switch (c)
        {
            case '"':  out.append("\\\""); break;
            case '\\': out.append("\\\\"); break;
            case '\n': out.append("\\n");  break;
            case '\r': out.append("\\r");  break;
            case '\t': out.append("\\t");  break;
            default: throw std::runtime_error("invalid control character in JSON string");
        }

        start = ++p;
    }

    if (p > start)
        out.append(start, p);

    out.push_back('"');
}

static void json_append_escaped_text(const fb::String *str, std::string &out)
{
    if (!str) {
        out += "null";
        return;
    }

    json_append_escaped_text({str->c_str(), str->size()}, out);
}

static void to_json(const msgs::KeyValue *kv, std::string &out)
{
    if (!kv) {
        out += "null";
        return;
    }

    const char *content = reinterpret_cast<const char *>(kv->value()->data());
    std::size_t length = kv->value()->size();
    bool is_utf8 = nplex::is_utf8_text({content, length});

    out += "{";
    json_append_text("key", out);
    out += ":";
    json_append_escaped_text(kv->key(), out);
    out += ",";

    json_append_text("value", out);
    out += ":";

    if (content == nullptr)
    {
        out += "null";
    }
    else if (is_utf8)
    {
        json_append_escaped_text({content, length}, out);
        out += ",";
        json_append_text("encoding", out);
        out += ":";
        json_append_text("text", out);
    }
    else
    {
        json_append_text(base64::to_base64({content, length}), out);
        out += ",";
        json_append_text("encoding", out);
        out += ":";
        json_append_text("base64", out);
    }

    out += "}";
}

static void to_json(const msgs::Update *upd, std::string &out)
{
    assert(upd);

    out += "{";
    json_append_text("rev", out);
    out += ":";
    json_append_number(upd->rev(), out);
    out += ",";

    json_append_text("username", out);
    out += ":";
    json_append_escaped_text(upd->username(), out);
    out += ",";

    json_append_text("timestamp", out);
    out += ":";
    json_append_text(nplex::to_iso8601(nplex::millis_t{upd->timestamp()}), out);
    out += ",";

    json_append_text("tx_type", out);
    out += ":";
    json_append_number(upd->tx_type(), out);

    if (upd->upserts() && upd->upserts()->size() > 0)
    {
        out += ",";
        json_append_text("upserts", out);
        out += ":[";

        auto len = upd->upserts()->size();

        for (decltype(len) i = 0; i < len; ++i)
        {
            to_json(upd->upserts()->Get(i), out);

            if (i < len - 1)
                out += ",";
        }

        out += "]";
    }

    if (upd->deletes() && upd->deletes()->size() > 0)
    {
        out += ",";
        json_append_text("deletes", out);
        out += ":[";

        auto len = upd->deletes()->size();

        for (decltype(len) i = 0; i < len; ++i)
        {
            const auto &key = upd->deletes()->Get(i);

            json_append_escaped_text(key, out);

            if (i < len - 1)
                out += ",";
        }

        out += "]";
    }

    out += "}";
}

// ==========================================================
// Export functions
// ==========================================================

static void export_journal(reader_t &reader, FILE *output)
{
    std::string json;
    ldb_entry_t entry;
    char *buf = nullptr;
    std::size_t len = 0;
    FILE *input = reader.file();
    scope_exit guard{[&] { free(buf); }};

    nplex::read_journal_header(input);

    fprintf(output, R"({"type":"journal"})" "\n");

    while (nplex::read_journal_record(input, entry, &buf, &len))
    {
        std::string_view content{static_cast<const char *>(entry.data), entry.data_len};
        auto upd = nplex::cast_to<msgs::Update>(content);

        json.clear();
        to_json(upd, json);
        fprintf(output, "%s\n", json.c_str());
    }
}

static void export_snapshot(reader_t &reader, FILE *output)
{
    auto input = reader.file();
    auto [rev, timestamp, content] = nplex::read_snapshot(input);

    auto snapshot = nplex::cast_to<msgs::Snapshot>(content);

    fprintf(output, R"({"type":"snapshot","rev":%)" PRIu64 R"(,"timestamp":"%s"})" "\n", 
        snapshot->rev(), nplex::to_iso8601(nplex::millis_t{snapshot->timestamp()}).c_str());

    if (snapshot->updates())
    {
        std::string json;

        for (auto upd : *snapshot->updates())
        {
            json.clear();
            to_json(upd, json);
            fprintf(output, "%s\n", json.c_str());
        }
    }
}

static int do_export(FILE *input, FILE *output)
{
    try
    {
        reader_t reader(input);

        auto magic_bytes = reader.magic_bytes();

        if (magic_bytes == SNAPSHOT_FILE_MAGIC_BYTES) {
            export_snapshot(reader, output);
            return EXIT_SUCCESS;
        }

        if (magic_bytes == LDB_MAGIC_BYTES_DAT) {
            export_journal(reader, output);
            return EXIT_SUCCESS;
        }

        throw nplex::nplex_exception("Unsupported file format");
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }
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
        "%s - export an Nplex snapshot or journal file as JSON.\n"
        "\n"
        "Usage:\n"
        "  %s [-h] [-V] [-o OUTPUT] [INPUT]\n"
        "\n"
        "Arguments:\n"
        "  INPUT                Journal or snapshot file (default: stdin).\n"
        "\n"
        "Options:\n"
        "  -h, --help           Show this help message and exit.\n"
        "  -V, --version        Show version information and exit.\n"
        "  -o, --output OUTPUT  Write output to FILE instead of stdout.\n"
        "\n"
        "Output format:\n"
        "  NDJSON (one JSON object per line).\n"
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

    return do_export(input, output);
}
