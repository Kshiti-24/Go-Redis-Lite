<p align="center"><img width="450" height="253" alt="image_e7a5f4b21" src="https://github.com/user-attachments/assets/aabdef62-59a3-4db1-81ae-658ba5cbadd3" />
</p>

# go-redis-lite

A Redis-inspired, in-memory data server built from scratch in Go.

`go-redis-lite` implements RESP2 over TCP and supports connections from `redis-cli` and compatible clients. It combines concurrent request processing, multiple data structures, blocking operations, transactions, persistence, and master-replica replication into a single, lightweight server.

Built entirely with Go's standard library, the project demonstrates the engineering behind modern data servers, from low-level protocol handling and synchronized storage to persistence and distributed communication.

## Features

- **RESP2 protocol:** Incremental request parsing, response serialization, pipelining, and TCP communication.
- **Concurrent server:** Goroutine-per-client architecture with synchronized shared storage.
- **Strings and expiration:** `SET`, `GET`, `INCR`, `EX`, and `PX`.
- **Lists:** Push, pop, range, length, and blocking pop with per-key waiter queues.
- **Streams:** `XADD`, `XRANGE`, and `XREAD`, including generated IDs and blocking reads.
- **Sorted sets:** Score-based ordering, rank, range, lookup, cardinality, and removal.
- **Bitmaps:** Bit manipulation, counting, string length, and AND/OR operations.
- **Geospatial operations:** Coordinate encoding, position lookup, distance calculation, and radius search.
- **Transactions:** `MULTI`, `EXEC`, and `DISCARD` with per-client transaction state.
- **Optimistic locking:** `WATCH` and `UNWATCH` using key-version tracking.
- **Pub/Sub:** Channel subscriptions, publishing, and subscribed-client command restrictions.
- **Authentication:** `AUTH` and basic ACL user/password management.
- **Persistence:** RESP-based AOF append/replay and partial RDB loading.
- **Replication:** Master-replica handshake, live write propagation, acknowledgement tracking, and `WAIT`.
- **Server inspection:** Basic `INFO replication` and `CONFIG GET` support.

## Quick Start

**Requirements:** Go version specified in `go.mod` (Go 1.27.0 or newer).

Start the server:

```bash
go run ./cmd/server --port 6379
```

Alternatively, build an executable:

```bash
go build -o go-redis-lite ./cmd/server
./go-redis-lite --port 6379
```

The server listens on `0.0.0.0:6379` by default.

Connect using `redis-cli`:

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET greeting "hello"
redis-cli -p 6379 GET greeting
```

## Docker

Build the image:

```bash
docker build -t go-redis-lite:local .
```

Run the server:

```bash
docker run --rm -p 6379:6379 -v redis-lite-data:/data go-redis-lite:local --appendonly yes --dir /data
```

The Dockerfile uses a multi-stage build and runs the server as an unprivileged user.

For persistence, mount a volume at the configured data directory and start the server with the appropriate `--dir` and AOF settings.

## Architecture

The server follows a layered architecture consisting of four primary components:

1. **TCP server:** Accepts client connections and manages their lifecycle.
2. **RESP protocol layer:** Parses incoming RESP2 frames and serializes responses.
3. **Command handler:** Validates commands, manages client sessions, and dispatches operations.
4. **Storage engine:** Maintains shared in-memory data structures and coordinates persistence and replication.

### Request lifecycle

```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"nodeSpacing": 16, "rankSpacing": 20, "padding": 5}}}%%
flowchart TD
    A[Redis Client] --> B[TCP Listener]
    B --> C[Client Goroutine]
    C --> D[RESP2 Parser]
    D --> E[Command Handler]
    E --> F{Session Validation}
    F --> G[Command Dispatch]
    G --> H[In-Memory Store]
    H --> I[RESP2 Response]
    I --> C
    H --> J[AOF Persistence]
    H --> K[Replica Propagation]
```

Each client connection maintains independent session state, including authentication, transaction queues, watched keys, and Pub/Sub subscriptions.

The shared store synchronizes concurrent operations. Handler-level synchronization separately protects persistence, replication, and subscription state.

## Supported Commands

| Category           | Commands                                                          |
| ------------------ | ----------------------------------------------------------------- |
| Connection         | `PING`, `ECHO`                                                    |
| Strings            | `SET`, `GET`, `INCR`                                              |
| Keys               | `TYPE`, `KEYS`                                                    |
| Lists              | `LPUSH`, `RPUSH`, `LRANGE`, `LLEN`, `LPOP`, `BLPOP`               |
| Streams            | `XADD`, `XRANGE`, `XREAD`                                         |
| Sorted sets        | `ZADD`, `ZRANGE`, `ZRANK`, `ZCARD`, `ZSCORE`, `ZREM`              |
| Bitmaps            | `SETBIT`, `GETBIT`, `STRLEN`, `BITCOUNT`, `BITOP AND`, `BITOP OR` |
| Geospatial         | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH`                        |
| Transactions       | `MULTI`, `EXEC`, `DISCARD`                                        |
| Optimistic locking | `WATCH`, `UNWATCH`                                                |
| Pub/Sub            | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`                             |
| Authentication     | `AUTH`, `ACL SETUSER`, `ACL GETUSER`, `ACL WHOAMI`                |
| Replication        | `REPLCONF`, `PSYNC`, `WAIT`                                       |
| Server             | `CONFIG GET`, `INFO replication`                                  |

Note:

- `KEYS` supports exact-key lookup and `*`.
- `GEOSEARCH` supports `FROMLONLAT` with `BYRADIUS`.
- `CONFIG GET` exposes selected configuration fields.
- ACL permission rules are not equivalent to Redis ACLs.
- RESP3 and pattern-based subscriptions are outside the current RESP2 scope

## Storage and Implementation Details

| Component          | Implementation                                     |
| ------------------ | -------------------------------------------------- |
| Strings            | Values with optional expiration timestamps         |
| Lists              | Slice-based storage with blocking waiter queues    |
| Streams            | Ordered entries with generated stream IDs          |
| Sorted sets        | Member-score map and sorted slice                  |
| Bitmaps            | Byte-backed string storage                         |
| Geospatial         | Interleaved coordinate bits and Haversine distance |
| Optimistic locking | Per-key version counters                           |
| Authentication     | SHA-256 password hashes                            |

The implementation uses Go synchronization primitives to coordinate concurrent clients and shared data access.

The project has no third-party Go module dependencies.

## Persistence

### Append-Only File (AOF)

Enable AOF with:

```bash
go run ./cmd/server --appendonly yes --dir .
```

The server:

- Creates or opens the configured append-only directory and manifest.
- Appends supported successful top-level write commands in RESP form.
- Replays the active incremental AOF file during startup.
- Supports `always` synchronization after individual appends.

### RDB Loading

The RDB loader supports:

- `REDIS0011` file headers.
- Supported metadata and database markers.
- String entries and supported length encodings.
- Integer-encoded strings.
- Second- and millisecond-based expiration metadata.

## Replication

The project implements a basic master-replica replication workflow:

1. A replica connects to its configured master.
2. The replica performs the `PING`, `REPLCONF`, and `PSYNC` handshake.
3. The master sends a full-sync response and an RDB payload.
4. Subsequent write commands are propagated to registered replicas.
5. Replica acknowledgements and offsets are tracked.
6. `WAIT` requests acknowledgements and observes the configured timeout.

## Configuration

| Flag               | Default           | Description                  |
| ------------------ | ----------------- | ---------------------------- |
| `--port`           | `6379`            | TCP listener port            |
| `--replicaof`      | Unset             | Master in `host port` format |
| `--dir`            | Current directory | Persistence directory        |
| `--dbfilename`     | Unset             | RDB file to load             |
| `--appendonly`     | `no`              | Enable AOF append/replay     |
| `--appenddirname`  | `appendonlydir`   | AOF directory                |
| `--appendfilename` | `appendonly`      | AOF filename base            |
| `--appendfsync`    | `everysec`        | AOF synchronization setting  |

Example:

```bash
go run ./cmd/server \
  --port 6379 \
  --appendonly yes \
  --dir .
```

## Testing and Benchmarks

Run the test suite:

```bash
go test ./...
```

Run benchmarks with allocation reporting:

```bash
go test -run=^$ -bench='.' -benchmem ./internal/server
```

Run the race detector where a compatible C toolchain is available:

```bash
go test -race -count=1 ./internal/server
```

The test suite covers:

- RESP parsing and serialization.
- Command handling and validation.
- Storage operations and expiration.
- Blocking list and stream operations.
- Pub/Sub and authentication.
- Transactions and optimistic locking.
- AOF replay and RDB loading.
- Replication and acknowledgement handling.
- Concurrent access paths.

### Benchmark Results

The following measurements are snapshots from the development environment, not performance guarantees.

**Environment:** Windows/amd64, AMD Ryzen 3 3250U.

#### Store microbenchmarks

| Benchmark              | ns/op | B/op | allocs/op |
| ---------------------- | ----: | ---: | --------: |
| Store Set              | 85.88 |    0 |         0 |
| Store Get Hit          | 63.71 |    0 |         0 |
| Store Get Miss         | 59.44 |    0 |         0 |
| Store Set Parallel     | 203.5 |    0 |         0 |
| Store Get Hit Parallel | 139.2 |    0 |         0 |
| Store ZAdd Update      | 856.3 |    0 |         0 |
| Store XAdd/XRange      |  3841 | 3498 |        25 |
| Store GeoSearch        | 26546 | 4416 |         6 |

#### Redis comparison

Measured against `redis:alpine` using Docker networking, 20 concurrent clients

| Workload  | Redis req/s | go-redis-lite req/s | Relative throughput |
| --------- | ----------: | ------------------: | ------------------: |
| SET (P=1) |      24,166 |              15,394 |               63.7% |
| GET (P=1) |      31,192 |              22,053 |               70.7% |

## Project Structure

```text
go-redis-lite/
├── cmd/
│   └── server/          # Executable entrypoint and TCP lifecycle
├── internal/
│   ├── config/          # Command and protocol constants
│   ├── helpers/         # Shared utilities
│   ├── protocol/        # RESP value representation
│   └── server/          # Handler, storage, persistence,
│                        # replication, tests and benchmarks
├── Dockerfile
├── .dockerignore
├── go.mod
└── go.sum
```

## Acknowledgements

Built this project while working through CodeCrafters' **Build Your Own Redis** challenge, using its staged milestones to implement Redis concepts step by step. Explored the design further through additional features, tests, and benchmarks.
