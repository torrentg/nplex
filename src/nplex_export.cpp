#include "common.hpp"
#include "journal_base.hpp"
#include "snapshot_base.hpp"
#include "schema.hpp"
#include "utils.hpp"
#include "base64.hpp"
#include "journal.h"
#include "utf8.h"
#include <filesystem>
#include <iostream>
#include <iterator>
#include <fstream>
#include <sstream>
#include <vector>
#include <cstdio>
#include <cinttypes>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <getopt.h>

#define APP_NAME "nplex_export"

static constexpr std::size_t BATCH_SIZE  = 10'000;
static constexpr std::size_t BATCH_BYTES = 1 * 1024 * 1024;

namespace fs = std::filesystem;
namespace msgs = nplex::msgs;

static FILE *output = nullptr;

// ==========================================================
// Support functions
// ==========================================================

enum class file_type_e : std::uint8_t { 
    SNAPSHOT, 
    JOURNAL, 
    UNKNOWN
};

static file_type_e detect_file_type(std::istream &in)
{
    char header[8] = {};

    if (!in.read(header, sizeof(header)))
        return file_type_e::UNKNOWN;

    if (std::memcmp(header, SNAPSHOT_FILE_MAGIC_BYTES, sizeof(header)) == 0)
        return file_type_e::SNAPSHOT;

    if (*reinterpret_cast<std::uint64_t *>(header) == LDB_DAT_MAGIC_NUMBER)
        return file_type_e::JOURNAL;

    return file_type_e::UNKNOWN;
}

static file_type_e detect_file_type(const fs::path &path)
{
    if (!fs::exists(path) || !fs::is_regular_file(path))
        throw std::runtime_error("File not found");

    std::ifstream file(path, std::ios::binary);

    if (!file.is_open())
        throw std::runtime_error("Unable to open file");

    return detect_file_type(file);
}

static std::string read_stdin()
{
    return {std::istreambuf_iterator<char>(std::cin), std::istreambuf_iterator<char>()};
}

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

    while (p < end)
    {
        unsigned char c = static_cast<unsigned char>(*p);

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
            case '\b': out.append("\\b");  break;
            case '\f': out.append("\\f");  break;
            case '\n': out.append("\\n");  break;
            case '\r': out.append("\\r");  break;
            case '\t': out.append("\\t");  break;
            default: {
                char buf[7];
                snprintf(buf, sizeof(buf), "\\u%04x", static_cast<int>(c));
                out.append(buf);
                break;
            }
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
    bool is_utf8 = (content && !utf8nvalid(reinterpret_cast<const utf8_int8_t *>(content), length));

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

static int export_snapshot(std::string_view data)
{
    try
    {
        auto snapshot = nplex::cast_to<msgs::Snapshot>(data);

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

        return EXIT_SUCCESS;
    }
    catch(const std::exception &e)
    {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }
}

static int export_journal_from_file(const fs::path &path)
{
    try
    {
        auto journal = nplex::open_journal_file(path, LDB_READONLY | LDB_RECOVER | LDB_CHECK);
        auto range = journal->range();

        if (range.first == 0) {
            fprintf(stderr, "Error: Empty journal file\n");
            return EXIT_FAILURE;
        }

        std::string json;
        nplex::read_journal_buffers_t buffers(BATCH_SIZE, BATCH_BYTES);
        nplex::read_journal_callback_f callback = [&json](const ldb_entry_t &entry) {
            std::string_view data{static_cast<const char *>(entry.data), entry.data_len};
            auto upd = nplex::cast_to<msgs::Update>(data);
            json.clear();
            to_json(upd, json);
            fprintf(output, "%s\n", json.c_str());
            return true;
        };

        fprintf(output, R"({"type":"journal"})" "\n");
        read_journal(journal, range.first, callback, buffers);

        return EXIT_SUCCESS;
    }
    catch(const std::exception &e)
    {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }
}

static int export_journal_from_string(const std::string &data)
{
    try
    {
        std::string json;
        const char *ptr = data.data();
        size_t len = data.size();

        auto header_len = nplex::parse_journal_header(ptr, len);

        ptr += header_len;
        len -= header_len;

        fprintf(output, R"({"type":"journal"})" "\n");

        while (true)
        {
            auto [content, consumed] = nplex::parse_journal_record(ptr, len);

            if (!consumed)
                break;

            auto upd = nplex::cast_to<msgs::Update>(content);

            json.clear();
            to_json(upd, json);
            fprintf(output, "%s\n", json.c_str());

            ptr += consumed;
            len -= consumed;
        }

        return EXIT_SUCCESS;
    }
    catch(const std::exception &e)
    {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }
}

static int export_from_stdin()
{
    try
    {
        std::string data = read_stdin();
        std::istringstream in(data, std::ios::binary);

        switch (detect_file_type(in))
        {
            case file_type_e::SNAPSHOT: {
                auto [rev, timestamp, content] = nplex::read_snapshot_from_string(data);
                return export_snapshot(content);
            }
            case file_type_e::JOURNAL:
                return export_journal_from_string(data);
            default:
                fprintf(stderr, "Error: Unsupported file format\n");
                return EXIT_FAILURE;
        }
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "Error: %s\n", e.what());
        return EXIT_FAILURE;
    }
}

static int export_from_file(const char *filename)
{
    try
    {
        fs::path path = filename;

        switch (detect_file_type(path))
        {
            case file_type_e::SNAPSHOT: {
                auto [rev, timestamp, content] = nplex::read_snapshot_from_file(path);
                return export_snapshot(content);
            }
            case file_type_e::JOURNAL:
                return export_journal_from_file(path);
            default:
                fprintf(stderr, "Error: Unsupported file format\n");
                return EXIT_FAILURE;
        }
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

static bool set_output_file(const char *filename)
{
    if (filename == nullptr)
        return false;

    if (output != nullptr) {
        fprintf(stderr, "Error: Option -o/--output can only be specified once\n");
        return false;
    }

    FILE *file = fopen(filename, "w");

    if (!file) {
        fprintf(stderr, "Error: Unable to open output file\n");
        return false;
    }

    output = file;
    return true;
}

int main(int argc, char *argv[])
{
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
                if (!set_output_file(optarg))
                    return EXIT_FAILURE;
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
        fprintf(stderr, "Error: no input file specified\n");
        return EXIT_FAILURE;
    }

    if (!output)
        output = stdout;

    int exit_code = EXIT_SUCCESS;

    if (remaining_args == 0)
        exit_code = export_from_stdin();

    if (remaining_args == 1)
        exit_code = export_from_file(argv[optind]);

    fclose(output);
    return exit_code;
}
