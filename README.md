# Distributed In-Memory NoSQL Database

[![tests](https://github.com/Wejerjrj/java-distributed-nosql/actions/workflows/tests.yml/badge.svg)](https://github.com/Wejerjrj/java-distributed-nosql/actions/workflows/tests.yml)
![Java: 11+](https://img.shields.io/badge/Java-11%2B-blue.svg?style=flat-square)
![Dependencies: Zero](https://img.shields.io/badge/Dependencies-Zero-orange.svg?style=flat-square)

A thread-safe key-value NoSQL database built in Java from scratch, with no external libraries in the core engine (JUnit is used only for tests).

It has a custom length-prefixed binary TCP protocol, an asynchronous write-ahead log (WAL) with snapshot compaction, master-replica replication, and secondary indexes built on a Trie and an AVL tree.

## Performance Benchmarks
Measured with `Benchmark.java`: 100 threads, 1,000,000 operations per phase, in memory only.

| Operation | Concurrency | Throughput (ops/sec) | Time (ms) |
| :--- | :--- | :--- | :--- |
| **READ (GET)** | 100 Threads | **~3,623,188 ops/sec** | 276 ms |
| **WRITE (SET)** | 100 Threads | **~405,351 ops/sec** | 2467 ms |

The table shows the median of 5 runs (30/12/2026). Output of those 5 runs (the header is printed once):

![Benchmark output of 5 runs: writes 379,795 to 433,651 ops/sec, reads 2,994,012 to 3,891,051 ops/sec](docs/benchmark-result.png)

> **How to read these numbers:** the median of 5 runs on my laptop (on battery), without JVM warm-up; between runs, writes ranged from about 380K to 434K ops/sec and reads from about 3.0M to 3.9M. They measure the storage engine directly, with no TCP and no disk (no WAL), so they are not what a client sees over the network.
>
> **Why reads are much faster than writes:** reads of different shards never wait for each other. Every write, however, also updates the Trie and the AVL tree, and both indexes share one global lock. That lock is the main write bottleneck: in 5 runs, the same write workload on the shards alone (without the indexes) was 5.7x to 14.4x faster.

## Core Features

* **Lock Striping**: memory is divided into 16 shards. Each shard has its own lock and its own LRU list, so reads of different shards run in parallel. Writes still meet at the global index lock (see Limitations).
* **LRU Eviction and TTL**: each shard evicts its least recently used key when full. Keys can expire; a background thread removes expired keys from the shards and from the indexes, one shard at a time. A read never returns an expired key, and PREFIX / RANGE never list one.
* **Asynchronous Write-Ahead Log (WAL)**: a producer-consumer design. A write is applied in memory, put in a `BlockingQueue` and answered at once; a background flusher thread writes the queue to disk in batches.
  * **Durability is a trade-off, on purpose:** the server answers "OK" *before* the write reaches the disk. A normal shutdown (including Ctrl+C) saves every queued write. A crash or power loss can lose the last writes that were still in the queue or in the OS cache.
  * **The log stores results, not actions:** `INCR` is logged as a `SET` of the new value, and keys with a TTL are logged with their absolute expiry time. Replaying an entry twice gives the same state, and a key does not get its full TTL back after a restart.
  * **Same order as memory:** a write changes memory and enters the queue while holding a lock for its key (one of 64 striped locks), so for every key the log order is the memory order.
  * **Compaction without data loss:** when the log has doubled since the last compaction (minimum 10,000 entries), a snapshot is written to a temporary file in the background. Writes that arrive meanwhile go to the old log and are also appended to the new file before it replaces the old one.
  * **Crash recovery:** a record cut in the middle by a crash is detected and removed on startup.
* **Master-Replica Replication**: replicas connect to the master, receive a full snapshot, then a live stream of changes. The stream also sends results (an `INCR` arrives as a `SET`), and writes to the same key reach the replica in the master's order. Replicas are read-only for clients. Replication is asynchronous (see Limitations).
* **Secondary Indexes**:
  * **Prefix Tree (Trie)**: prefix search in O(K) for a prefix of length K.
  * **AVL Tree**: self-balancing tree for alphabetical range queries in O(log N + results).
  * *Both stop early once the page limit (100 keys) is reached, so a large query does not fill the JVM memory.*
* **Binary TCP Protocol**: each command is an argument count followed by length-prefixed UTF strings, so values may contain spaces, quotes or JSON. It is built on standard blocking sockets (`java.net.Socket`) and `DataInputStream` / `DataOutputStream`, with one thread per connection from a pool of 100.

## Project Structure

```text
java-distributed-nosql/
├── build.xml                   # Apache Ant build file
├── docs/                       # Benchmark screenshot
├── .github/workflows/tests.yml # CI: runs `ant clean build` on Java 11
├── lib/                        # JUnit JARs (tests only)
├── src/
│   ├── main/java/
│   │   ├── network/            # TCP protocol, master and replica nodes
│   │   └── store/              # Storage engine, WAL and indexes
│   └── test/java/
│       └── store/              # JUnit 5 tests and the benchmark
├── build/                      # Compiled classes (generated by Ant)
└── dist/                       # Packaged JAR (generated by Ant)
```

## Architecture: The Write Path (SET Command)

```mermaid
sequenceDiagram
    autonumber
    participant Client as TCP Client
    participant Server as DatabaseServer
    participant WAL as WalDecorator
    participant Store as ShardedCacheStore
    participant Shard as CacheShard
    participant Disk as master.log (Disk)

    Client->>Server: Send Binary Protocol (SET)
    Server->>Server: lock key stripe (replication order)
    Server->>WAL: set("key", "value")

    rect rgb(40, 44, 52)
    Note over WAL, Shard: In memory: key stripe lock, shard lock, global index lock
    WAL->>WAL: lock key stripe (log order)
    WAL->>Store: innerStore.set("key", "value")
    Store->>Shard: route via hash(key) % 16
    Shard-->>Store: returns (evictedKey if any)
    Store->>Store: copy key state into Trie / AVL (global index lock)
    WAL->>WAL: queue entry ["SET", "key", "value"], unlock
    end

    Server->>Server: send result to replicas, unlock
    Server-->>Client: "OK"

    rect rgb(40, 44, 52)
    Note over WAL, Disk: Background: written to disk after the client already got "OK"
    WAL->>Disk: Flusher thread takes entries from the queue and writes them
    end
```

## Architectural Decisions and Trade-offs

* **Why Lock Striping instead of one global ReadWriteLock?**
  A global `ReentrantReadWriteLock` was tried first. But an LRU cache moves a node to the head of its list on every read, so every read is really a write, and all access became serial. With 16 shards, two operations only wait for each other when their keys are in the same shard. The indexes still use one global lock, which is why writes are slower than reads.
* **Why an asynchronous WAL?**
  Calling `flush()` on the disk for every `SET` limits the database to the speed of the disk. Answering first and writing in batches in the background gives much lower latency. The price is that a crash can lose the last writes; a normal shutdown loses nothing.
* **Why are log entries results and not actions?**
  An action like `INCR` changes the state again each time it is replayed. A result like "counter = 42" can be replayed any number of times. This makes compaction and replica sync safe even when the same entry is seen twice.
* **Why no automatic failover?**
  Promoting a replica automatically during a network split can create two masters ("split brain"). Doing it safely needs a consensus algorithm such as Raft or Paxos, which is out of scope. So if the master stops, writes stop until it is restarted. Because replication is asynchronous, a replica can also be slightly behind the master: this design gives neither strict consistency nor automatic high availability.

## Getting Started

### Prerequisites
* Java Development Kit (JDK) 11 or higher.
* Apache Ant.

### 1. Build the Project
Clean, compile, run all tests, and package the JAR. From the project root:
```bash
ant clean build
```

### 2. Run the Nodes (Separate Terminals)
```bash
# Start the Master Node (port 9000, WAL in master.log)
java -jar dist/database-master.jar

# Start a Replica Node (port 9001, in memory only, read-only, syncs from the master)
java -cp build/classes network.ReplicaNode
```

### 3. Connect with the Interactive Client
The client connects to the master on `localhost:9000`.
```bash
java -cp build/classes network.DatabaseClient
```

## Running the Tests

```bash
ant test
```

Main test files:
* `WalBugTest.java`: restarts the database from its log after concurrent writes, compaction, INCR, TTL expiry, too-long values and a crash in the middle of a record, and checks that every key comes back unchanged.
* `WalPersistenceTest.java`: recovery from the async queue and from a truncated binary log.
* `ConcurrencyTest.java`: 1,000 concurrent `INCR` tasks on a pool of 100 threads, and 200 mixed index read/write tasks on a pool of 50 threads.
* `IndexExpiryTest.java`: expired keys never stay in PREFIX / RANGE results, and racing SET / DELETE leave the indexes equal to the data.
* `ReplicationIntegrationTest.java` and `ReplicationBugTest.java`: snapshot and live stream over real sockets, INCR during a sync, write order on the replica, and read-only replicas.

## Supported Commands and Interactive Demo

| Command | Syntax | Description |
| :--- | :--- | :--- |
| **SET** | `SET <key> <value>` | Stores a key-value pair (values may contain spaces or JSON). |
| **SET_EX** | `SET_EX <key> <value> <sec>` | Stores a pair that expires after the given number of seconds. |
| **GET** | `GET <key>` | Returns the value of a key. |
| **DELETE**| `DELETE <key>` | Removes a key and its index entries. |
| **EXISTS**| `EXISTS <key>` | Returns 1 if the key exists, 0 otherwise. |
| **INCR** | `INCR <key>` | Atomically adds 1 to an integer value (creates it with 1). |
| **TTL** | `TTL <key>` | Remaining seconds (rounded down), -1 if no expiry, -2 if missing. |
| **FLUSHALL**| `FLUSHALL` | Clears all data and indexes. |
| **PREFIX**| `PREFIX <string>` | Keys that start with the string (up to 100). |
| **RANGE** | `RANGE <start> <end>` | Keys in the alphabetical range, inclusive (up to 100). |

On a replica, the write commands (`SET`, `SET_EX`, `DELETE`, `INCR`, `FLUSHALL`) return an error: send them to the master.

**Example Terminal Session:**
```text
Connected to database!
> SET user:1 {"name": "Alice", "role": "admin"}
OK
> SET user:2 {"name": "Bob", "role": "user"}
OK
> PREFIX user:
user:1, user:2
> SET_EX temp_token 49fb2a 10
OK
> TTL temp_token
(integer) 9
> EXIT
Disconnected.
```

## Limitations and Future Improvements

* **Global lock on the secondary indexes (AVL / Trie):** the shards allow parallel access, but every write also takes one global `ReentrantReadWriteLock` to update the indexes. This is the main write bottleneck (see Benchmarks). Possible fix: shard the indexes too, or update them asynchronously.
* **Crash can lose the last writes:** the WAL is asynchronous (see Core Features). The log is forced to disk (`fsync`) only on compaction and on shutdown. A synchronous mode, or an fsync every N milliseconds, would make the window smaller at the cost of latency.
* **Asynchronous replication:** the master does not wait for replicas, so a replica can be behind, and writes acknowledged by the master can be missing on a replica if the master crashes.
* **Full resync after every disconnection:** there is no replication offset, so a replica that reconnects clears its data and receives a full snapshot again. A fix would be a replication backlog (ring buffer) with offsets, like Redis or Kafka.
* **Memory and pauses during a full sync:** the master builds the full key list in memory, and writes wait while the snapshot is being sent to a new replica. A planned fix is a paginated cursor at the `CacheShard` level that streams the snapshot in small batches.
* **Key and value size:** keys and values are limited to 65,535 bytes (UTF-8), the limit of `writeUTF` used by the protocol and the log. Longer values are refused with an error.
* **Evictions are not logged:** if the data is larger than the capacity, LRU evictions are not in the log, so after a restart a different set of keys can be evicted.
* **Expiry uses the master's clock:** expiry times in the log are absolute. If the system clock jumps, keys expire earlier or later.
* **Pages can be short:** PREFIX and RANGE skip expired keys that the cleaner has not removed yet, so a page can hold fewer than 100 keys even when more exist.
* **Log format:** log entries are `SET`, `SET_AT`, `DELETE` and `FLUSHALL`. Logs written by older versions (with `SET_EX` and `INCR`) are still read; their TTL keys get their full time again once, and the next compaction rewrites them in the new format.
