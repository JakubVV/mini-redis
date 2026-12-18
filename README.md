# mini-redis

An in-memory key-value server written in Rust on top of Tokio. It speaks RESP,
so it works with the official `redis-cli`. The project is inspired by the
mini-redis tutorial from the Tokio documentation.

## Running

```bash
cargo run --release          # port 6379
cargo run --release -- 6380  # another port
redis-cli -p 6380 PING
```

Stop it with Ctrl+C. The server then closes open connections and exits.

## Supported commands

| Command | Description |
|---|---|
| `PING [msg]` | `PONG`, or a copy of `msg` |
| `ECHO msg` | returns `msg` |
| `GET key` | the value, or nil |
| `SET key value [EX s \| PX ms]` | store a value, optionally with a time to live |
| `DEL key [key ...]` | number of removed keys |
| `EXISTS key [key ...]` | number of existing keys |

## Design

- `frame`: RESP frames, with a parser (`check` and `parse`) and serialization (`encode`).
- `connection`: reads and writes frames on a `TcpStream` through a buffer.
- `cmd`: turns a frame into a command and runs it against the database.
- `db`: the database, split into 16 shards. Each shard has its own `Mutex`, its own
  map of keys and its own background task that removes expired keys.
- `server`: the accept loop, a limit of 250 concurrent connections (`Semaphore`)
  and shutdown on a signal.
- `shutdown`: broadcasts the shutdown signal to the connections.

Key expiration works in two ways. An expired key is dropped when it is accessed,
and the background task removes untouched keys after their deadline. Deadlines
are kept in a `BTreeSet`, and a `Notify` wakes the task when a key with an
earlier deadline shows up.

## Robustness

A single client should not be able to stop the server. Frames can be nested at
most 8 levels deep, an incomplete frame can take at most 64 MiB, and an error on
one connection only closes that connection.

Failed `accept` calls (for example when the process runs out of file
descriptors) are retried with an exponential backoff, and the server gives up
only after about two minutes of failures.

A connection that stays silent for 5 minutes, or that stops reading its replies
for 5 minutes, is closed, so such clients cannot hold on to the 250 connection
slots. A client that stopped reading also cannot keep the server from shutting
down.

## Tests

```bash
cargo test
```

Unit tests live next to the code in each module: the RESP parser, command
parsing and execution, the database (expiration, background purging, sharding,
concurrent access), connection handling (frames split over several reads,
several frames in one read, size limit) and the shutdown signal.

Integration tests are in `tests/`:

- `tests/server.rs` runs the whole server on real TCP sockets (a port picked by
  the OS): all commands, error replies, pipelining, requests sent byte by byte,
  large and binary values, expiration, many clients at once, the connection
  limit, timeouts, shutdown and hostile clients.
- `tests/cli.rs` starts the compiled binary: command line arguments, a port that
  is already taken and a clean stop on SIGINT.

Coverage is measured with [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov):

```bash
cargo install cargo-llvm-cov
cargo llvm-cov
```

At the time of writing about 98% of lines are covered. The main thing left
uncovered is the retry loop for failed `accept` calls, which needs the process
to run out of file descriptors.

## Performance

Measured with `redis-benchmark -t set,get -c 50 -n 1000000 -P 16 -r 1000000 -q`
on a `--release` build, under WSL2 (16 threads), with the client and the server
on the same machine. Values are thousands of requests per second, averaged over
5 runs.

| Version | SET | GET |
|---|---|---|
| without `TCP_NODELAY` | 15.8 | 15.8 |
| with `TCP_NODELAY`, one lock | 569 | 669 |
| with `TCP_NODELAY`, 16 shards | 648 | 737 |
| with `TCP_NODELAY`, 64 shards | 683 | 735 |

The biggest gain came from disabling Nagle's algorithm: replies are small and
sent one by one, so with pipelining they waited for the client's delayed ACKs.
Sharding added another 10 to 14 percent.

## Limitations

No persistence, no pub/sub and no authentication. The server listens on
`127.0.0.1` only.

Memory is not limited globally. There is no `maxmemory` equivalent, so enough
`SET` calls can use up all available RAM. On top of the stored data, every
connection may buffer up to 64 MiB of an unfinished frame, which in the worst
case adds up to about 16 GiB for 250 connections (the buffer is released when
the connection closes).

Keys must be valid UTF-8, unlike in Redis, where keys are arbitrary bytes.
