# Nplex Networking

Nplex uses a small binary protocol over a plain TCP connection. The protocol is
designed for low latency and low serialization overhead.

TLS transport is not implemented by the server. 
It must be provided by a separate proxy or gateway if needed (see [haproxy.cfg](../conf/haproxy.cfg)).

## PROXY Protocol

Nplex supports [PROXY protocol](https://www.haproxy.org/download/2.4/doc/proxy-protocol.txt)
v1 and v2. It can use the original client address and port instead of the
address of a load balancer or reverse proxy.

The behavior is controlled by `proxy_protocol` and
`proxy_trusted_hosts`:

| Mode | Behavior |
|------|----------|
| `none` | A PROXY header is rejected. |
| `optional` | A valid header is accepted; a direct connection is also accepted. |
| `required` | The connection must start with a valid PROXY header. |

Only direct peers listed in `proxy_trusted_hosts` are allowed to supply a
PROXY header. An empty list means that all peer addresses are trusted. The
default list contains `127.0.0.1` and `::1`.

In the `optional` and `required` modes, the PROXY header, if present, must
precede the first Nplex network frame:

```text
+-----------------------+------------------+------------------+-----
| PROXY protocol header |   Nplex frame 1  |   Nplex frame 2  | ...
+-----------------------+------------------+------------------+-----
```

## Network Frame

Each message exchanged over TCP has the following format:

```text
+----------------+----------------+-----------------------------------+
|     length     |    checksum    |              content              |
+----------------+----------------+-----------------------------------+
|    4 bytes     |    4 bytes     |              N bytes              |
|  (big-endian)  |  (big-endian)  |           (FlatBuffer)            |
+----------------+----------------+-----------------------------------+
```

| Field | Type | Description |
|-------|------|-------------|
| `length` | `uint32` | Size of `content` in bytes (`N`). It excludes the 8-byte frame header and is encoded in network byte order (big-endian). |
| `checksum` | `uint32` | CRC-32C (Castagnoli) checksum of `content`, encoded in network byte order (big-endian). |
| `content` | `N bytes` | A serialized FlatBuffer `Message`. The type and fields are defined in [`schema3.fbs`](../src/schema3.fbs). |

Incoming messages undergo both FlatBuffer validation and checksum verification. 
FlatBuffer parsing detects structural issues, while CRC-32C detects transmission 
or buffer corruption.

## Connection Lifecycle

A typical session is as follows:

```mermaid
---
config:
  sequence:
    actorMargin: 250
---
sequenceDiagram
    participant C as Client
    participant S as Server

    C->>S: TCP connect

    opt PROXY protocol
        C->>S: PROXY header
    end

    C->>S: Login Request
    S-->>C: Login Response

    Note over C,S: After login, operations are independent and may interleave.

    opt After N ms of server inactivity
        S-->>C: KeepAlive
    end

    opt Get Snapshot
        C->>S: Snapshot Request
        S-->>C: Snapshot Response
    end

    opt Stream Updates
        C->>S: Updates Request
        S-->>C: Updates Response
        loop Database changes
            S-->>C: UpdatesPush
            C->>S: UpdatesAck
        end
    end

    opt Submit Transaction
        C->>S: Submit Request
        S-->>C: Submit Response
    end

    opt Monitor sessions
        C->>S: Sessions Request
        S-->>C: Sessions Response
        loop Stream enabled
            S-->>C: SessionsPush
        end
    end

    opt Ping
        C->>S: Ping Request
        S-->>C: Ping Response
    end
```

The composition and available options for the messages are defined in the [`schema3.fbs`](../src/schema3.fbs) schema file.

## Operations

* **Login**: establishes a session with the server, providing authentication, 
  schema compatibility, user limits, and ACL information. The login must complete 
  within the configured timeout.
* **Get Snapshot**: retrieves a consistent database snapshot at a requested
  revision. `rev = 0` asks for the latest available snapshot. The snapshot is
  returned in one `SnapshotResponse`; it is not split across network frames.
* **Get Updates**: starts an update stream from an explicit revision.
  `rev = 0` means the server's current revision at stream creation. The initial
  state is sent as `UpdatesResponse` followed by `UpdatesPush` messages.
* **Submit Transaction**: Submits an atomic transaction. 
  Submissions are only allowed once the session is synchronized. The server validates 
  its feasibility and returns a response, then writes asynchronously the update to 
  disk. An accepted transaction does not mean it is committed. Clients must track 
  the expected revision, `erev` arrives in its updates stream to consider it committed.
* **Monitor Sessions**: returns the active sessions visible to the user.
  `stream = true` additionally requests connection and disconnection
  notifications. If the user lacks monitor permission, the list is returned
  empty.
* **Ping**: sends a payload and receives the same payload in `PingResponse`,
  primarily for connectivity and latency checks.

The generic message union and all operation-specific fields are documented in
[`schema3.fbs`](../src/schema3.fbs).

You can obtain the value for the `schema` field in the login message by running the following commands:

```bash
flatc -b --schema schema3.fbs
hash=$(sha256sum schema3.bfbs | cut -c1-8)
printf '0x%sU\n' "$hash"
```

## Update Acknowledgements and Lag

After an update stream is accepted, the server sends `UpdatesPush` messages
containing a current revision (`crev`) and the revision represented by the
message (`urev`). The client acknowledges the highest revision it has
processed with `UpdatesAck.urev`.

Acknowledging one revision implicitly acknowledges all preceding revisions.
This avoids the need to acknowledge every push. The client is considered
`LIVE` when it has acknowledged the revision at which the server left
catch-up mode.

If the client falls behind, the server tracks the lag from the oldest
unacknowledged update and applies `max-lag-millis` and `lag-policy` from the
user configuration:

* `disconnect` closes the session with `ERR_MAX_LAG_EXCEEDED`.
* `resync` does not immediately close the session.

The server also limits retained update history with
`output-queue-max-bytes`. When that history is exhausted, the session cannot
continue reliably from the current stream and must resynchronize.

## Error Handling and Disconnects

Nplex does not send an explicit disconnection notification. A client that
wants to leave should close the underlying TCP connection.

The server may close a connection for these reasons:

| Code | Meaning |
|------|---------|
| `ERR_CLOSED_BY_LOCAL` | Closed by server-side shutdown or administration. |
| `ERR_CLOSED_BY_PEER` | The peer closed the TCP connection or EOF was received. |
| `ERR_LOGIN_TIMEOUT` | Authentication did not complete within the allowed timeout. |
| `ERR_INPUT_OVERFLOW` | The incoming data buffer exceeded its configured maximum. |
| `ERR_MSG_ERROR` | A malformed, corrupted, or structurally invalid message was received. |
| `ERR_MSG_UNEXPECTED` | A valid message was received in a state where it is not allowed. |
| `ERR_USR_NOT_FOUND` | The specified username does not exist. |
| `ERR_USR_INVL_PWD` | The username and password do not match. |
| `ERR_USR_MAX_CONN` | The user reached its maximum concurrent connections. |
| `ERR_MAX_CONN` | The server reached its global concurrent-session limit. |
| `ERR_UNSUPPORTED_API` | The client schema hash is not supported by the server. |
| `ERR_MAX_LAG_EXCEEDED` | An update stream exceeded `max-lag-millis` with `lag-policy = disconnect`. |
| `ERR_OUT_OF_SYNC` | An acknowledgement revision is inconsistent with the server stream. |
| `ERR_DATA_RETRIEVAL` | Reading snapshot or update data failed internally. |
| `ERR_PROXY_HEADER` | A required, invalid, or untrusted PROXY header prevented connection setup. |

These codes are server-side diagnostic values and are not serialized as an
application response. Reconnect attempts should establish a new login and
resynchronize as required.
