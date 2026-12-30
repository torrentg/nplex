# Nplex Dependencies

Nplex keeps its dependency footprint minimal. Every third-party project is carefully selected based on two core principles: simplicity and proven stability.

## Static

These are the libraries that are statically bundled within the `deps/` directory of the Nplex project.

| Library | Description | License |
|---------|-------------|---------|
| [FastGlobbing](https://github.com/Robert-van-Engelen/FastGlobbing) | Wildcard pattern matching | BSD-3, CPOL |
| [counted_ptr](https://github.com/torrentg/counted_ptr) | Reference-counted smart pointer | MIT |
| [cstring](https://github.com/torrentg/cstring) | Immutable C-string with reference counting | LGPL-3.0 |
| [journal](https://github.com/torrentg/journal) | Log-structured append-only storage | MIT |
| [cqueue](https://github.com/torrentg/cqueue) | Circular queue | LGPL-3.0 |
| [base64](https://github.com/tobiaslocker/base64) | Base64 encoder / decoder | MIT |
| [utf8.h](https://github.com/sheredom/utf8.h) | UTF-8 string functions | Unlicense |
| [inih](https://github.com/benhoyt/inih) | INI file parser | BSD-3-Clause |
| [fast-crc32](https://github.com/corsix/fast-crc32/) | Fast CRC32 implementation | MIT, zlib |
| [croncpp](https://github.com/mariusbancila/croncpp) | A library for handling cron expressions | MIT |
| [libproxyprotocol](https://github.com/kosmas-valianos/libproxyprotocol) | Proxy protocol parsing library | LGPL-3.0 |
| [jsmn](https://github.com/zserge/jsmn) | Minimalistic JSON parser | MIT |
| [doctest](https://github.com/doctest/doctest) | Testing framework | MIT |

## Shared

These are the libraries that are expected to be installed as system packages rather than bundled within the project.

| Library | Description | License |
|---------|-------------|---------|
| [{fmt}](https://github.com/fmtlib/fmt) | String formatting | MIT |
| [libuv](https://github.com/libuv/libuv) | Cross-platform async I/O | MIT |
| [flatbuffers](https://github.com/google/flatbuffers) | Memory efficient serialization library | Apache-2.0 |
| [spdlog](https://github.com/gabime/spdlog) | Fast C++ logging library | MIT |
| [jemalloc](https://github.com/jemalloc/jemalloc) | A general purpose malloc implementation | FreeBSD |
