#include "common.hpp"
#include "exception.hpp"
#include "storage.hpp"
#include "journal_base.hpp"
#include "snapshot_base.hpp"
#include "utils.hpp"
#include "base64.hpp"
#include "journal.h"
#include "utf8.h"
#include <fmt/core.h>
#include <filesystem>
#include <fstream>
#include <vector>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <getopt.h>

#define APP_NAME "nplex_export"

static constexpr std::size_t BATCH_SIZE    = 10'000;
static constexpr std::size_t BATCH_BYTES   = 1 * 1024 * 1024;
static constexpr std::size_t BATCH_FACTOR  = 2;

namespace fs = std::filesystem;
using namespace nplex::msgs;

// ==========================================================
// File type detection
// ==========================================================

enum class file_type_e : std::uint8_t { 
    SNAPSHOT, 
    JOURNAL, 
    UNKNOWN
};

static file_type_e detect_file_type(const fs::path &path)
{
    char header[8] = {};

    std::ifstream ifs(path, std::ios::binary);
    if (!ifs.read(header, sizeof(header)))
        return file_type_e::UNKNOWN;

    if (std::memcmp(header, SNAPSHOT_FILE_MAGIC_BYTES, sizeof(header)) == 0)
        return file_type_e::SNAPSHOT;

    if (*reinterpret_cast<std::uint64_t *>(header) == LDB_DAT_MAGIC_NUMBER)
        return file_type_e::JOURNAL;

    return file_type_e::UNKNOWN;
}

// ==========================================================
// JSON functions
// ==========================================================

template<typename T, std::enable_if_t<std::is_integral_v<T>, int> = 0>
static void json_append_number(T value, std::string &out)
{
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

static void to_json(const KeyValue *kv, std::string &out)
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

static void to_json(const Update *upd, std::string &out)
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

static void to_json(const Snapshot *snp, std::string &out)
{
    assert(snp);

    out += "{";
    json_append_text("rev", out);
    out += ":";
    json_append_number(snp->rev(), out);

    if (snp->updates())
    {
        out += ",";
        json_append_text("updates", out);
        out += ":[";

        auto updates = snp->updates();
        auto len = updates->size();

        for (decltype(len) i = 0; i < len; i++)
        {
            to_json(updates->Get(i), out);

            if (i < len - 1)
                out += ",";
        }

        out += "]";
    }

    out += "}";
}

static std::string update_to_json(const char *data, std::size_t len)
{
    assert(data);
    assert(len > 0);

    if (!data || len == 0)
        return "<invalid update>";

    auto verifier = fb::Verifier(reinterpret_cast<const std::uint8_t *>(data), len);

    if (!verifier.VerifyBuffer<nplex::msgs::Update>(nullptr))
        return "<invalid update>";

    auto update = fb::GetRoot<nplex::msgs::Update>(data);
    std::string str;

    str.reserve(len * 2);
    to_json(update, str);

    return str;
}

static std::string snapshot_to_json(const char *data, std::size_t len)
{
    assert(data);
    assert(len > 0);

    if (!data || len == 0)
        return "<invalid snapshot>";

    auto verifier = fb::Verifier(reinterpret_cast<const std::uint8_t *>(data), len);

    if (!verifier.VerifyBuffer<nplex::msgs::Snapshot>(nullptr))
        return "<invalid snapshot>";

    auto snapshot = fb::GetRoot<nplex::msgs::Snapshot>(data);
    std::string str;

    str.reserve(len * 2);
    to_json(snapshot, str);

    return str;
}

// ==========================================================
// Export functions
// ==========================================================

static void export_snapshot(const fs::path &path)
{
    auto [rev, timestamp, content] = nplex::read_snapshot_file(path);
    auto json = ::snapshot_to_json(content.data(), content.size());
    printf("%s\n", json.c_str());
}

static void export_journal(const fs::path &path)
{
    auto journal = nplex::open_journal_file(path, LDB_READONLY | LDB_RECOVER | LDB_CHECK);
    auto range = journal->range();

    if (range.first == 0)
        return;

    std::vector<char> buf(BATCH_BYTES, 0);
    ldb_entry_t entries[BATCH_SIZE] = {};
    auto seq = range.first;
    auto to_seq = range.second;

    while (seq <= to_seq)
    {
        std::size_t want = std::min(BATCH_SIZE, static_cast<std::size_t>(to_seq - seq + 1ULL));
        std::size_t num = 0;

        int rc = journal->read(seq, entries, want, buf.data(), buf.size(), &num);

        if (rc != LDB_OK && rc != LDB_ERR_NOT_FOUND)
            throw nplex::nplex_exception("error reading journal: {}", ldb_strerror(rc));

        for (std::size_t i = 0; i < num; ++i) {
            auto json = ::update_to_json(static_cast<const char *>(entries[i].data), entries[i].data_len);
            printf("%s\n", json.c_str());
        }

        // Buffer exhausted: entries[num] contains next entry but data == NULL
        if (num < want)
        {
            // Case: reached end of this journal
            if (entries[num].seqnum == 0)
                return;

            // Case: buffer too short
            std::size_t need = static_cast<std::size_t>(entries[num].data_len) + 32;
            std::size_t new_size = buf.size();

            while (new_size < need)
                new_size *= BATCH_FACTOR;

            buf.resize(new_size);
        }

        if (num > 0)
            seq = entries[num - 1].seqnum + 1;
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

static void print_help(FILE *out)
{
    fprintf(out,
        "%s - export nplex snapshot or journal files as JSON.\n"
        "\n"
        "Usage:\n"
        "  %s [-h] [-V] FILE [FILE ...]\n"
        "\n"
        "Options:\n"
        "  -h, --help       Show this help message and exit.\n"
        "  -V, --version    Show version info and exit.\n"
        "\n"
        "Output format:\n"
        "  NDJSON (one JSON object per line).\n",
        APP_NAME, APP_NAME
    );
}

static int export_file(const char *argv)
{
    try
    {
        fs::path path(argv);

        switch (detect_file_type(path))
        {
            case file_type_e::SNAPSHOT:
                export_snapshot(path);
                break;
            case file_type_e::JOURNAL:
                export_journal(path);
                break;
            default:
                fprintf(stderr, "Error reading %s: unsupported file format\n", argv);
                break;
        }

        return EXIT_SUCCESS;
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "Error reading %s: %s\n", argv, e.what());
        return EXIT_FAILURE;
    }
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        print_help(stdout);
        return EXIT_FAILURE;
    }

    int opt = 0;

    static struct option long_opts[] = {
        {"help",    no_argument, 0, 'h'},
        {"version", no_argument, 0, 'V'},
        {0, 0, 0, 0}
    };

    while ((opt = getopt_long(argc, argv, "hV", long_opts, nullptr)) != -1)
    {
        switch (opt)
        {
            case 'h':
                print_help(stdout);
                return EXIT_SUCCESS;
            case 'V':
                version();
                return EXIT_SUCCESS;
            default:
                print_help(stdout);
                return EXIT_FAILURE;
        }
    }

    if (optind >= argc) {
        fprintf(stderr, "%s: FILE is required\n", APP_NAME);
        return EXIT_FAILURE;
    }

    int exit_code = EXIT_SUCCESS;

    for (int i = optind; i < argc; ++i)
        exit_code |= export_file(argv[i]);

    return exit_code;
}
