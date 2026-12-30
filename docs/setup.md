# Getting Started

This document explains how to build and run Nplex.

## Building

### Prerequisites

Install the required system packages according to your distro (see [Dependencies](dependencies.md)): 

`C++ compiler, cmake, pkg-config, fmtlib, libuv, flatbuffers, spdlog, jemalloc`

### Compile (release mode)

```bash
git clone https://github.com/torrentg/nplex.git
cd nplex
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)
```

This produces three binaries in the `build/` directory:

| Binary       | Description |
|--------------|-------------|
| `nplex`      | The database server |
| `nplex_export` | Export file contents as JSON |
| `nplex_import` | Import JSON contents into binary format |

## Running Nplex

### Getting help

```bash
./nplex --help
```

```
Nplex is a key-value stream database.

Usage:
  nplex -D DATADIR [OPTION]...

Options:
  -D, --datadir DATADIR  Database directory.
  -a, --addr HOST:PORT   Address to listen on (ex: localhost:14022).
  -l, --log LOGLEVEL     Log level (trace, debug, info, warning, error).
  -F, --fsync[=on|off]   Set fsync mode (on/off).
  -d, --daemon           Run the program as a daemon.
  -V, --version          Output version information, then exit.
  -h, --help             Show this help, then exit.

Signals:
  SIGHUP                 Recreate log file (when daemonized).
  SIGINT                 Graceful shutdown.
  SIGTERM                Graceful shutdown.
  SIGPIPE                Ignored.

Exit status:
  0  Success.
  1  Error.

Nplex home page: <https://github.com/torrentg/nplex>.
```

### Launching Nplex

```bash
./nplex -D /path/to/datadir
```

If the directory does not exist, Nplex creates it automatically. 
If the [`nplex.ini`](../conf/nplex.ini) configuration file does not exist, 
Nplex creates a default one.

See the [Configuration Reference](config.md) section below for a full 
description of all settings.

See the [Files Overview](files.md) section for details on the structure and 
purpose of each file in the Nplex data directory.

### Running a client

Nplex requires a client library to interact with the database. The reference client is
[nplex-cpp](https://github.com/torrentg/nplex-cpp). Follow its instructions to install 
and compile some examples.

```bash
# Example: run the functional tests
./functests -u admin -p s3cr3t -s localhost:14022

# Example: run the stress test (flooder)
./flooder -u admin -p s3cr3t -s localhost:14022 -n 50000 -m 30
```

### Support Tools

Use `nplex_export` and `nplex_import` to convert journal and snapshot files from binary to JSON and vice versa.

```bash
./nplex_export -h
./nplex_export /path/to/datadir/snapshot-1234.dat | gzip > snapshot-1234.json.gz
./nplex_export /path/to/datadir/journal-2048.dat

./nplex_import -h
./nplex_import -o snapshot-1234-copy.dat snapshot-1234.json.gz
gunzip ./snapshot-1234.json.gz | ./nplex_import > snapshot-1234-copy.dat
```

## Advanced Build Options

Quick reference for development and quality checks.

```bash
# Address + Undefined Behavior Sanitizers
cmake -DENABLE_SANITIZERS=ON ..
make -j$(nproc)

# Thread Sanitizer (cannot be combined with ENABLE_SANITIZERS)
cmake -DENABLE_THREAD_SANITIZER=ON ..
make -j$(nproc)

# Profiling
cmake -DENABLE_PROFILER=ON ..
make -j$(nproc)
./nplex -D test
gprof ./nplex gmon.out

# Flame graph
cmake -DCMAKE_BUILD_TYPE=RelWithDebInfo \
      -DCMAKE_CXX_FLAGS="-fno-omit-frame-pointer" \
      -DCMAKE_C_FLAGS="-fno-omit-frame-pointer" ..
sudo sysctl -w kernel.perf_event_paranoid=1
perf record -F 999 -g ./nplex -D test
perf script | stackcollapse-perf.pl | flamegraph.pl > flamegraph.svg
firefox flamegraph.svg

# System calls
cmake -DCMAKE_BUILD_TYPE=RelWithDebInfo \
      -DCMAKE_CXX_FLAGS="-fno-omit-frame-pointer" \
      -DCMAKE_C_FLAGS="-fno-omit-frame-pointer" ..
strace -ff -T -k -o trace ./nplex --fsync=off -D test

# Code coverage
cmake -DENABLE_COVERAGE=ON ..
make -j$(nproc)

# Valgrind
cmake ..
make -j$(nproc)
valgrind --tool=memcheck --leak-check=yes --track-fds=yes ./nplex -D test -l debug

# Clang compiler instead of gcc
cmake -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ ..
make -j"$(nproc)"

# clang-tidy (uncomment CMAKE_CXX_CLANG_TIDY in CMakeLists.txt)
cmake ..
make -j$(nproc)

# cppcheck
cppcheck -v -D__GNUC__ --std=c++20 --force --enable=all --inconclusive \
  --suppress=missingIncludeSystem --suppress=unusedFunction \
  --suppress=noExplicitConstructor --suppress=normalCheckLevelMaxBranches \
  --suppress=*:deps/* -ideps -Ideps -Isrc src

# Lines of code
cloc --exclude-content="automatically generated" src

# Code complexity
pip install lizard
lizard -C 20 --language cpp --exclude src/schema.hpp src/*.[ch]pp

# HAProxy redirecting to Nplex
haproxy -db -f conf/haproxy.cfg
```
