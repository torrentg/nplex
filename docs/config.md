# Nplex Configuration

The configuration file ([`nplex.ini`](../conf/nplex.ini)) uses the INI format.

Below is a complete reference of all parameters.

Comments can be introduced with either `#` or `;`. \
String values may be enclosed in double quotes, but this is optional.

## Global Section

| Parameter | Default | Description |
|-----------|---------|-------------|
| `addr` | `localhost:14022` | Address and port to listen on. |
| `log-level` | `info` | Log verbosity.<br/>Supported values: `trace`, `debug`, `info`, `warning`, `error`. |
| `fsync` | `false` | Call fsync after journal writes (slow). |
| `proxy-protocol` | `optional` | Proxy protocol policy.<br/>Supported values: `none`, `optional`, `required`. |
| `proxy-trusted-hosts` | `"127.0.0.1, ::1"` | Comma-separated list of trusted proxy hosts.<br/>Empty value means all hosts are trusted. |
| `max-sessions` | `64` | Maximum number of concurrent sessions.<br/>`0` for unlimited. |
| `msg-max-bytes` | `2MB` | Limits the number of updates in a single network message.<br/>`0` for unlimited. |
| `write-queue-max-entries` | `1000` | Maximum queued updates awaiting disk write.<br/>`0` for unlimited. |
| `write-queue-max-bytes` | `350MB` | Maximum queued bytes awaiting disk writing.<br/>`0` for unlimited. |
| `write-flush-max-entries` | `50` | Maximum updates per disk write batch.<br/>`0` for unlimited. |
| `write-flush-max-bytes` | `25MB` | Maximum bytes per disk write batch.<br/>`0` for unlimited. |
| `tombstone-max-entries` | `1500` | Maximum number of tombstones. When exceeded, the oldest tombstones are purged.<br/>`0` for unlimited. |
| `tombstone-max-age` | `20000` | Maximum tombstone age in revisions before eligible for purging.<br/>`0` for unlimited. |
| `tombstone-min-age` | `5` | Minimum tombstone age in revisions before eligible for purging. |
| `cache-max-entries` | `50000` | Maximum number of updates in the in-memory cache.<br/>`0` for unlimited. |
| `cache-max-bytes` | `500MB` | Maximum number of bytes in the in-memory cache.<br/>`0` for unlimited. |
| `journal-max-entries` | `100000` | Recommended maximum number of journal entries.<br/>`0` for disabled. |
| `journal-max-bytes` | `100MB` | Recommended maximum journal size in bytes.<br/>`0` for disabled. |
| `journal-cron` | `""` | Cron expression for journal rotation.<br/>Empty value disables rotation. |
| `journal-pattern` | `%Y%m%d-%q-%Q` | Pattern for journal file names.<br/>Supports strftime placeholders, `%q` and `%Q` for min and max revisions. |
| `snapshot-max-entries` | `50000` | Recommended maximum cumulated update entries.<br/>`0` for disabled. |
| `snapshot-max-bytes` | `50MB` | Recommended maximum snapshot size in bytes.<br/>`0` for disabled. |
| `snapshot-cron` | `""` | Cron expression for snapshot creation.<br/>Empty value disables creation. |
| `snapshot-pattern` | `%Q` | Pattern for snapshot file names.<br/>Supports strftime placeholders and `%Q` for snapshot revision. |

When a key is deleted, a tombstone entry is retained to prevent resurrection during concurrent
operations.

## `[user-defaults]` Section

Default values applied to all users unless overridden in their individual section.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `active` | `true` | Enables or disables the user account. |
| `can-force` | `false` | Allows committing transactions despite conflicts. |
| `can-monitor` | `false` | Allows monitoring events from other sessions. |
| `max-connections` | `5` | Maximum number of concurrent connections for the user.<br/>`0` for unlimited. |
| `keepalive-millis` | `3000` | Maximum idle time between outbound messages, in milliseconds.<br/>A keepalive is sent if no other message is available.<br/>`0` to disable |
| `output-queue-max-bytes` | `50MB` | Recommended maximum output queue size in bytes.<br/> Allocated on demand and released when unused. Serves both as a memory usage limit and as the history buffer used to calculate client lag. If insufficient history is retained, lag will be reported as NaN. Should be at least the maximum volume of updates generated within the configured lag window.<br/>`0` for unlimited. |
| `max-lag-millis` | `30000` | Maximum allowed update lag in milliseconds.<br/>A session is considered LIVE when its update lag remains below this threshold. Lag is measured from the oldest unacknowledged update currently being tracked.<br/>`0` for unlimited. |
| `lag-policy` | `resync` | Policy applied when a LIVE client exceeds the configured maximum lag.<br/>Supported values: `disconnect`, `resync`. |

## User Sections (e.g. `[admin]`, `[jdoe]`)

Each user is declared as an INI section.

User parameters inherit from `[user-defaults]` and can be overridden individually.

| Parameter | Default |Description |
|-----------|---------|-------------|
| `password` | none | User password (plain text). |
| `active` | inherited | Override default active status. |
| `can-force` | inherited | Override default force permission. |
| `can-monitor` | inherited | Override default monitoring permission. |
| `max-connections` | inherited | Override default max connections. |
| `keepalive-millis` | inherited | Override default keepalive interval. |
| `output-queue-max-bytes` | inherited | Override default maximum output queue size in bytes. |
| `max-lag-millis` | inherited | Override default maximum output message lag in milliseconds. |
| `lag-policy` | inherited | Override default lag policy. |
| `acl` | none | Access control rule.<br/>Format: `[crud]:<glob pattern>`.<br/>Multiple `acl` entries are allowed.<br/>They are evaluated *in order* (first match applies). |

Example user section:

```ini
[jdoe]
password = s3cr3t
acl = -r--:/sensors/**
acl = -ru-:/actuators/**
acl = cru-:/alarms/**
```

This gives to the user `jdoe`:
- Read-only access to keys under `/sensors/`.
- Read and update access to keys under `/actuators/`.
- Create, read, and update access to keys under `/alarms/`.
- No access to any other keys.
