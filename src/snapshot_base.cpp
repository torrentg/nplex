#include "snapshot_base.hpp"
#include "buildinfo.hpp"
#include "exception.hpp"
#include "logger.hpp"
#include "utils.hpp"
#include <fstream>
#include <cstring>

namespace fs = std::filesystem;

// ==========================================================
// Internal (static) functions
// ==========================================================

namespace {

struct snapshot_file_header_t
{
    std::uint8_t magic[8] = {0};
    std::uint32_t schema2_hash = 0;
    std::uint32_t checksum = 0;
    std::uint64_t rev = 0;
    std::uint64_t timestamp = 0;
};

bool is_valid_header(const snapshot_file_header_t &header)
{
    if (std::memcmp(header.magic, SNAPSHOT_FILE_MAGIC_BYTES, sizeof(header.magic)) != 0)
        return false;

    if (header.schema2_hash != SCHEMA2_HASH)
        return false;

    if (header.rev == 0)
        return false;

    return true;
}

snapshot_file_header_t read_snapshot_file_header(const fs::path &path)
{
    snapshot_file_header_t header{};
    std::ifstream file(path, std::ios::binary);

    if (!file)
        throw nplex::nplex_exception("unable to open file");

    file.read(reinterpret_cast<char *>(&header), sizeof(header));

    if (!file)
        throw nplex::nplex_exception("unable to read snapshot header");

    if (!is_valid_header(header))
        throw nplex::nplex_exception("invalid snapshot header");

    return header;
}

} // unnamed namespace

// ==========================================================
// snapshot_file_t methods
// ==========================================================

nplex::snapshot_file_t::snapshot_file_t(const std::filesystem::path &filepath) : file_path(filepath)
{
    file_size = fs::file_size(filepath);
    last_write = fs::last_write_time(filepath);
    auto header = ::read_snapshot_file_header(filepath);
    rev = header.rev;
    timestamp = millis_t{header.timestamp};
}

// ==========================================================
// nplex journal functions
// ==========================================================

std::tuple<nplex::rev_t, nplex::millis_t, std::string> nplex::read_snapshot(const fs::path &path)
{
    std::streampos file_size = 0;
    snapshot_file_header_t header{};
    std::ifstream ifs(path, std::ios::binary);

    LOG_TRACE("Reading file {}", path.filename().string());

    if (!ifs)
        throw nplex_exception("failed to open file");

    ifs.seekg(0, std::ios::end);
    file_size = ifs.tellg();

    ifs.seekg(0, std::ios::beg);
    ifs.read(reinterpret_cast<char *>(&header), sizeof(header));

    if (!ifs)
        throw nplex_exception("invalid snapshot file");

    if (!is_valid_header(header))
        throw nplex_exception("invalid snapshot header");

    auto snapshot_size = static_cast<std::size_t>(file_size) - sizeof(header);
    std::string snapshot(snapshot_size, '\0');

    ifs.read(snapshot.data(), static_cast<std::streamsize>(snapshot_size));

    if (!ifs)
        throw nplex_exception("failed to read file");

    auto checksum = nplex::crc32(snapshot.data(), snapshot.size());

    if (checksum != header.checksum)
        throw nplex_exception("checksum mismatch");

    return {header.rev, millis_t{header.timestamp}, snapshot};
}

std::tuple<nplex::rev_t, nplex::millis_t, std::string> nplex::read_snapshot(FILE *fp)
{
    if (!fp)
        throw nplex_exception("invalid file");

    snapshot_file_header_t header{};

    if (fread(&header, sizeof(header), 1, fp) != 1)
        throw nplex_exception("failed to read snapshot header");

    if (!is_valid_header(header))
        throw nplex_exception("invalid snapshot header");

    std::string content;
    char buf[8192];

    while (size_t n = std::fread(buf, 1, sizeof(buf), fp))
        content.append(buf, n);

    if (std::ferror(fp))
        throw nplex_exception("file read error");

    auto checksum = nplex::crc32(content.data(), content.size());
    if (checksum != header.checksum)
        throw nplex_exception("checksum mismatch");

    return {header.rev, millis_t{header.timestamp}, std::move(content)};
}

void nplex::write_snapshot(rev_t rev, millis_t timestamp, std::string_view data, const fs::path &path)
{
    std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
    if (!ofs)
        throw nplex_exception("failed to open snapshot file");

    auto checksum = nplex::crc32(data.data(), data.size());
    auto ts = static_cast<std::uint64_t>(timestamp.count());

    snapshot_file_header_t header{
        .schema2_hash = SCHEMA2_HASH,
        .checksum = checksum,
        .rev = rev,
        .timestamp = ts
    };

    memcpy(&header.magic, SNAPSHOT_FILE_MAGIC_BYTES, sizeof(header.magic));

    ofs.write(reinterpret_cast<const char *>(&header), sizeof(header));
    ofs.write(data.data(), static_cast<std::streamsize>(data.size()));

    if (!ofs)
        throw nplex_exception("failed to write snapshot content");

    ofs.close();
}

void nplex::write_snapshot(rev_t rev, millis_t timestamp, std::string_view data, FILE *fp)
{
    auto checksum = nplex::crc32(data.data(), data.size());
    auto ts = static_cast<std::uint64_t>(timestamp.count());

    snapshot_file_header_t header{
        .schema2_hash = SCHEMA2_HASH,
        .checksum = checksum,
        .rev = rev,
        .timestamp = ts
    };

    memcpy(&header.magic, SNAPSHOT_FILE_MAGIC_BYTES, sizeof(header.magic));

    if (fwrite(&header, sizeof(header), 1, fp) != 1)
        throw nplex_exception("failed to write snapshot header");

    if (fwrite(data.data(), 1, data.size(), fp) != data.size())
        throw nplex_exception("failed to write snapshot content");
}
