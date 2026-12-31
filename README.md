# Nplex

A reactive, key-value database with ACID guarantees, designed for scenarios where
low-latency reads, real-time change notification, and minimal resource consumption 
matter.

## Features

**Core database**

- **Key-value**. Text keys, arbitrary binary values.
- **Client-server**. Clients connect over TCP using a compact binary protocol.
- **Persistence**. Append-only journal with periodic snapshots.
- **ACID**. Atomic, consistent, isolated, and durable transactions.
- **Snapshots**. Retrieve a consistent database state at any revision.
- **Streaming**. Stream updates since a given revision.
- **ACL security**. CRUD permissions over key patterns.

**What makes it different**

- **Blazing-fast**. Data lives in client memory. Reads never hit the server.
- **Reactive**. Clients receive real-time change notifications.
- **Monitoring**. Tracks event delivery times to detect if a client falls behind the stream.
- **High throughput**. Sub-millisecond ping latency and high transaction throughput.
- **Low resource footprint**. Minimal CPU, memory, and disk usage.

**Transaction features**

- Serializable transactions using optimistic concurrency control (OCC).
- Isolation levels (read committed, repeatable read, and serializable).
- Preconditions (assert selected keys have not changed since the transaction revision).
- Force mode (bypass serialization checks; restricted by ACL permissions).

## How It Works

1. The client connects and authenticates.
2. The client requests a snapshot at a specific revision.
3. The server sends a snapshot filtered according to the client's permissions.
4. The client requests a stream of updates since a given revision.
5. The server sends all existing updates filtered according to the client's permissions.
6. The server pushes subsequent updates in real time, filtered according to the client's permissions.
7. The client creates a transaction (tx) to read and modify data.
8. The transaction accesses the in-memory data, never contacting the server.
9. The client submits a transaction to the server with some changes.
10. The server validates the update against the current database state.
11. The server responds to the client accepting or rejecting the tx (not yet committed).
12. The server persists the update to disk.
13. The server broadcasts the update to all connected clients (tx is committed).
14. The client applies the received updates to its local copy.

Each accepted transaction increments the database revision. Every key-value pair
is tagged with the revision that last modified it. Transactions are atomic and
serializable. Transactions are validated by the server at commit time; those that 
would violate serializability are rejected and must be retried.

Transactions are managed on the client side. Each client maintains a local copy
of the database state and supports READ_COMMITTED, REPEATABLE_READ, and
SERIALIZABLE isolation levels. Transactions that can no longer preserve their
isolation guarantees are automatically invalidated.

## Clients

The only way to interact with Nplex is through a client library. There is no built-in CLI
or GUI - you write the client that fits your use case.

Currently available:

| Library | Language | Notes |
|---------|----------|-------|
| [nplex-cpp](https://github.com/torrentg/nplex-cpp) | C++20 | High performance client.<br/>It can sustain >40,000 commits/s on a modest machine (NUC7i7BNH). |

## Current Limitations

| Area | Constraint |
|------|-----------|
| Clients | Tens of concurrent clients (~50) |
| Data size | Must fit in memory (~300 MB) |
| Configuration | Clients are pre-declared in config file |
| Metrics | No Prometheus/SNMP export yet |
| Replication | No Raft-based replication yet |

## Use Case Example - Industrial SCADA

Consider a **car chassis assembly line** - a set of robots and mechanisms controlled by PLCs.
Most data points (sensors, actuators, setpoints) are known in advance.

Several modules share configuration and live data through Nplex:

```
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│   I/O    │    │  Stats   │    │  Control │    │  Display │
│  module  │    │  module  │    │  module  │    │  module  │
└────┬─────┘    └────┬─────┘    └─────┬────┘    └─────┬────┘
     └───────────────┴───────┬────────┴───────────────┘
                         ┌───┴───┐
                         │ Nplex │
                         └───────┘
```

- **I/O**. Reads from physical devices (Modbus, Mqtt, PLCs) and writes values to Nplex. Reacts to
  variable changes notified by Nplex by sending commands to actuators.
- **Stats**. Computes KPIs, counters, and statistics in real time as data arrives, storing
  results back into Nplex.
- **Control**. Business rules that operate on system state: alarms, actuation orders. Can be
  organized into sub-modules (energy, general, safety…).
- **Display**. A web application (e.g. Java) serving dashboards over HTTPS + WebSockets.
  Shows a command panel (alarms, KPIs), SVG-based system diagrams, and live data updates
  powered by Nplex reactivity + WebSockets.
- **Nplex**. It manages system configuration and state preservation while ensuring durable
  data persistence and integrity. Controlled redistribution of data across components.

## Project Status

- Initial development complete.
- Missing some features to become a full product (replication, metrics, ...).
- The project is being developed in my spare time.
- No active installations at this time.

**Bottom line:** Nplex can be a good fit if you need tight control over this piece of your
architecture and are willing to invest time in it. 
Otherwise, consider established alternatives such as [etcd](https://etcd.io/), [NATS JetStream](https://nats.io/jetstream/), or [Apache Ignite](https://ignite.apache.org/) depending on your requirements.

## Documentation

- [Files](docs/files.md) - Description of file formats used by Nplex.
- [Setup](docs/setup.md) - Instructions for building, running, and using Nplex tools.
- [Configuration](docs/config.md) - All configuration parameters with defaults and descriptions.
- [Networking](docs/networking.md) - Protocol and message formats used by Nplex.
- [Dependencies](docs/dependencies.md) - External projects that Nplex depends on and its licenses.
- [History](docs/history.md) - The story behind Nplex: motivations and lessons learned.

## Maintainers

This project is maintained by Gerard Torrent ([torrentg](https://github.com/torrentg/)).

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.

For third-party licenses, see [Dependencies](docs/dependencies.md).
