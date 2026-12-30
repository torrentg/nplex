# Nplex Files

Nplex stores data in regular files.

Integral types use the machine's native byte order (typically little-endian on x86-64 systems).

All Nplex files are organized in a directory structure so related files remain grouped logically.

The Nplex data directory contains:

| File | Description |
|------|-------------|
| `nplex.ini` | Configuration file.<br/>Automatically created during initial setup.<br/>See [Configuration Reference](config.md). |
| `journal.dat` | Append-only transaction journal.<br/>Binary file containing db serialized updates.<br/>Do not modify it while Nplex is running. |
| `journal.idx` | Index file used to speed journal reads.<br/>It is recreated automatically if not found at startup.<br/>Do not modify it while Nplex is running. |
| `journal-XXX.dat` | Journal segment containing previous entries.<br/>Its contents remain accessible in read-only mode.<br/>Segments are created according to the configuration rules. |
| `journal-XXX.idx` | Index file corresponding to archived journal segments.<br/>It is recreated automatically if not found at usage time.<br/>You can remove it safely if needed. |
| `snapshot-XXX.dat` | Database snapshot at a given revision.<br/>Created according to configuration rules.<br/>Can be deleted as long as enough data remains to reconstruct the entire revision history.<br/>Deletion may slow down snapshot creation for clients. |
| `nplex.log` | Log file (when running as daemon with `-d`).<br/>SIGHUP signal triggers recreation of the log file (logrotate). |
| `README.md` | Brief description of purpose of each file.<br/>Automatically created by Nplex when initializing the directory.<br/>Can be safely deleted. |

## Design Principles

### 1. Simplicity and Reliability

Nplex favors simple, reliable, and well-established mechanisms over custom or unnecessarily complex solutions.
Files are ordinary filesystem objects that operators can manage directly using standard tools. Operations such as copying, moving, renaming, or compressing files are part of the intended maintenance workflow, even while Nplex is running.
The goal is to keep storage management straightforward, predictable, and independent of specialized administration tools.

### 2. Leverage the Operating System

Modern Linux filesystems already provide sophisticated and highly optimized storage mechanisms. Nplex builds upon these capabilities rather than attempting to reinvent them.
For example, the journal-based storage engine takes advantage of the filesystem cache to minimize disk I/O and avoid implementing a custom caching layer.

### 3. Transparency and Openness

Nplex aims to make its storage as transparent and accessible as possible.
File formats are documented, allowing their contents to be understood and processed independently of Nplex. The storage format is not intended to be an opaque implementation detail.
This reduces dependence on Nplex-specific tools and makes inspection, troubleshooting, and recovery easier.

### 4. Performance by Design

Performance is a fundamental design requirement, not an afterthought.
Nplex uses binary storage formats to minimize processing overhead and memory consumption. Data is serialized using FlatBuffers, enabling efficient access and reducing the need for parsing, copying, and memory allocation.
The objective is to achieve high performance without introducing unnecessary complexity.

### 5. Portability and Interoperability

Although Nplex uses binary formats internally, its files can be exported to NDJSON (Newline Delimited JSON), a simple, human-readable, and widely supported format.
This allows data to be inspected and processed using standard tools, independently of Nplex.
NDJSON also provides a format-independent representation of the data, facilitating migration if the internal binary format changes in future versions.

## Journal Files

Journal files maintain a complete history of database updates, similar to a Write-Ahead Log (WAL). Conceptually, they are append-only files indexed by sequence number.

Nplex supports partitioned journals consisting of:

* Head (`journal.dat`): The active journal file, where new entries are appended.
* Segments (`journal-*.dat`): Additional read-only journal files containing entries from earlier sequence ranges.

Journal partitioning can be performed automatically based on file size, entry count, or time-based criteria (see the configuration file). Alternatively, the jtools utility allows journal files to be split and merged manually.

Nplex automatically detects gaps and overlaps between journal files and determines the best sequence of files to use.

### Journal Data File Format

Journal .dat files contain the journal data. These files are managed by the [journal](https://github.com/nplex/journal) library, which guarantees data integrity, prevents gaps in the journal, handles crash recovery and concurrent read/write access, and provides utilities for working with these files.

```txt
    header        record1          data1          record2       data2
┌──────┴──────┐┌─────┴─────┐┌────────┴────────┐┌─────┴─────┐┌─────┴─────┐...
  magic bytes     seqnum1       raw bytes 1       seqnum2    raw bytes 2
     format       length1         padding         length2      padding
    metadata      chksum1                         chksum2
```

**Header Format**

| Field | Type | Description |
|-------|------|-------------|
| `magic1` | `char[8]` | A constant value used to identify the file as a journal file.<br/>Fixed value: `NPLEXDAT` |
| `format` | `uint32` | The version of the journal file format.<br/>Currently supported value: `3` |
| `padding` | `uint32` | Reserved space for alignment purposes. |
| `magic2` | `char[8]` | Fixed value: `NPLEXLOG`. |
| `schema` | `uint32` | `SCHEMA1_HASH` value (see below).<br/>Used to ensure the binary compatibility of the content. |
| `metadata` | `char[52]` | Currently unused. |

Commands to obtain the `SCHEMA1_HASH` value:
```bash
flatc -b --schema schema1.fbs
hash=$(sha256sum schema1.bfbs | cut -c1-8)
printf '0x%sU\n' "$hash"
```

**Record Format**

| Field | Type | Description |
|-------|------|-------------|
| `seqnum` | `uint64` | The unique, monotonically increasing identifier for each journal entry.<br/>No gaps allowed. |
| `length` | `uint32` | The length in bytes of the data field. |
| `checksum` | `uint32` | A checksum of the data to ensure integrity.<br/>Computed using the CRC-32C (Castagnoli) algorithm.<br/>Computed over the fields `seqnum`, `length`, and `data`. |
| `data` | `N bytes` | The serialized data associated with the operation.<br/>Contains a flatbuffer Update object (see [schema1.fbs](../src/schema1.fbs)). |
| `padding` | `char[0..7]` | Optional padding.<br/>Ensures that the next record starts at an 8-byte aligned offset. |

### Journal Index File Format

Journal .idx files contain the journal index of the journal data file with the same name and the .dat extension. If missing, these files are automatically recreated by the library when opening a journal; note that this process can be resource-intensive if the data file is very large.

```txt
     header      record1       record2
┌──────┴──────┐┌─────┴─────┐┌─────┴─────┐...
  magic bytes     offset1      offset2
     format
     seqnum1
```

**Header Format**

| Field | Type | Description |
|-------|------|-------------|
| `magic` | `char[8]` | A constant value used to identify the file as an index file.<br/>Fixed value: `NPLEXIDX` |
| `format` | `uint32` | The version of the index file format.<br/>Currently supported value: `3` |
| `padding` | `uint32` | Reserved space for alignment purposes. |
| `seqnum1` | `uint64` | The sequence number of the first journal entry in the index file. |

**Record Format**

The first record corresponds to the first journal entry in the `.dat` file (sequence number `seqnum1`). The second record corresponds to `seqnum1 + 1`, and so on. Subsequent records follow in order, each pointing to the offset of its corresponding journal entry.

| Field | Type | Description |
|-------|------|-------------|
| `offset` | `uint64` | The offset from the beginning of the .dat file of the corresponding journal entry in the .dat file. |

## Snapshot Files

Snapshot files store a database state at a fixed revision. They consist of a binary FlatBuffers Snapshot payload preceded by a header for file identification, content metadata, and integrity verification.

```txt
     header          data
┌──────┴──────┐┌───────┴───────┐
  magic bytes       Snapshot
    schema
   checksum
      etc
```

**Header Format**

| Field | Type | Description |
|-------|------|-------------|
| `magic` | `char[8]` | A constant value used to identify the file as a snapshot file.<br/>Fixed value: `NPLEXSNP` |
| `schema` | `uint32` | `SCHEMA2_HASH` value (see below).<br/>Used to ensure the binary compatibility of the content. |
| `checksum` | `uint32` | A checksum of the snapshot data to ensure integrity.<br/>Computed using the CRC-32C (Castagnoli) algorithm.<br/>Computed over the snapshot data following the header. |
| `rev` | `uint64` | Revision number of the snapshot. |
| `timestamp` | `uint64` | The timestamp of the revision update in milliseconds from Unix epoch time. |

Commands to obtain the `SCHEMA2_HASH` value:
```bash
flatc -b --schema schema2.fbs
hash=$(sha256sum schema2.bfbs | cut -c1-8)
printf '0x%sU\n' "$hash"
```

**Data Format**

The snapshot data contains a serialized FlatBuffers Snapshot object as defined in [schema2.fbs](../src/schema2.fbs). This object represents the complete state of the database at the given revision.

## JSON Files

JSON files store human-readable representations of journals or snapshots. They are typically used for debugging, inspection, or data interchange.
These JSON files can be imported or exported using the `nplex_import` and `nplex_export` tools.

All files are NDJSON (Newline Delimited JSON) formatted, meaning each JSON object is separated by a newline character. There is an initial JSON object indicating the type of the file.

Supported strings have the following limitations:

* Only the following escape characters are allowed: `\n`, `\t`, and `\r`.
* Unicode escape sequences (`\uXXXX`) are not supported.
* Time values must be represented as UTC ISO-8601 strings (for example: `"2026-12-29T18:28:27.642Z"`).

### JSON Journal Format

A journal consists of a header followed by an update for each revision. Updates are sequentially ordered by revision with no gaps between them. The starting revision does not have to be `1`, as it corresponds to the first revision in the journal or segment.

```txt
{"type":"journal"}
{"rev":1, ...}
{"rev":2, ...}
{"rev":3, ...}
...
```

Example (beautified):

```json
{
  "type": "journal"
}
{
  "rev": 42,
  "username": "jdoe",
  "timestamp": "2026-12-29T18:28:27.643Z",
  "tx_type": 4,
  "upserts": [
    {
      "key": "rct.gates.1.value",
      "value": "BAAAAA==",
      "encoding": "base64"
    },
    {
      "key": "rct.gates.1.open",
      "value": "true",
      "encoding": "text"
    }
  ],
  "deletes": [
    "rct.gates.2.value",
    "rct.gates.2.open",
    "rct.gates.3.value",
    "rct.gates.3.open"
  ]
}
...
```

### JSON Snapshot Format

A snapshot consists of a header followed by an update for each revision containing active data at the time of the snapshot. Updates are ordered by revision, though gaps may exist if intermediate revisions contained no data or had their data overwritten by subsequent revisions. Note that snapshot updates never contain delete entries.

```txt
{"type":"snapshot","rev":50000,"timestamp":"2026-12-29T18:46:15.042Z"}
{"rev":15, ...}
{"rev":34, ...}
...
```

Example (beautified):

```json
{
  "type": "snapshot",
  "rev": 50000,
  "timestamp": "2026-12-29T18:46:15.042Z"
}
{
  "rev": 49363,
  "username": "jdoe",
  "timestamp": "2026-12-29T18:46:15.019Z",
  "tx_type": 9,
  "upserts": [
    {
      "key": "compressor.t61.temperature",
      "value": "17",
      "encoding": "text"
    }
  ]
}
...
```
