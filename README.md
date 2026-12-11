# minibroker

[![ci](https://github.com/BilalWarraich/minibroker/actions/workflows/ci.yml/badge.svg)](https://github.com/BilalWarraich/minibroker/actions/workflows/ci.yml)

A small message broker in Go with its own disk-backed commit log. Not trying to compete
with Kafka or NATS, I wanted to understand what's underneath them by building the pieces:
an append-only segmented log with checksums and crash recovery, fsync policies and group
commit, offset-based consumers with durable acks, plus the in-memory side (fan-out,
backpressure, sharded locks) over gRPC streaming.

Publishers send messages to a subject, subscribers get them through a gRPC server stream,
either live or starting from any offset in the log.

- [Storage: the commit log](#storage-the-commit-log) — on-disk format, recovery, fsync, group commit, what's guaranteed
- [Replication](#replication) — followers, acks=all, manual failover with epoch fencing
- [How it works](#how-it-works) — fan-out, backpressure, wildcards, replay
- [Performance](#performance) — benchmarks for the log and the broker

![demo](docs/demo.gif)

*Top left: the broker. Right: two subscribers (alice, bob) on `orders`. Bottom left: publishing,
including a burst of 5 concurrent publishes. Then bob disconnects and gets cleaned up, and on
ctrl+c the broker shuts down gracefully and tells the remaining subscriber why.*

```
  pub ──► Publish(topic) ──► broker ──┬──► sub chan (buffered) ──► Subscribe stream ──► client A
                                      ├──► sub chan (buffered) ──► Subscribe stream ──► client B
                                      └──► sub chan (full!)    ──► dropped, kicked after N in a row
```

## Storage: the commit log

Run the broker with `-data-dir` and every subject gets its own append-only log on disk
(`internal/commitlog`, no grpc or broker code in it). Without `-data-dir` everything stays in
memory like before.

```
data/
  topics/
    orders.created/
      00000000000000000000.log   records 0..N
      00000000000000000000.idx   4 bytes per record: byte position in .log
      00000000000000004096.log   next segment starts at offset 4096
      00000000000000004096.idx
  consumers/
    billing/orders.created       8 bytes: next offset for group "billing"
```

**Record format** (big endian, 24 byte header):

```
| crc32c | length | offset | unix nanos | payload ... |
    4        4        8          8
```

The crc covers everything after it, so a torn or flipped-bit record is caught on read and on
recovery. A segment is named after its first offset and sealed (fsynced) once it passes
`-segment-bytes`, then `-retention-bytes` deletes the oldest segments of a subject.

**Recovery.** On startup the last segment is scanned record by record; the first one with a
short read, an impossible length, a wrong offset or a bad crc marks the end of the valid data
and everything after it is truncated (that's what a crash in the middle of a write leaves).
Its index is rebuilt from the log, so the active index never needs fsyncing. Sealed segments
trust their index for a fast start, but every read still checks the crc, and corruption in the
middle of the log is an error, never silently cut off.

**fsync policies** (`-sync`), 256 byte records, one writer, ext4:

| policy | what a crash can lose | append | throughput |
|---|---|---|---|
| `never` | process crash: nothing, power cut: whatever the OS hadn't flushed | ~1.6 µs | ~155 MB/s |
| `interval` (default, every 100ms) | process crash: nothing, power cut: up to ~100ms | ~1.7 µs | ~150 MB/s |
| `always` | nothing that was acknowledged | ~500 µs | ~0.5 MB/s |

Waiting for the disk is ~300x slower, which is the whole durability trade-off in one table.

**Group commit.** With `sync=always` an append writes its record under the log's lock, then
waits for the disk *without* holding it. Whoever finds no fsync running starts one that covers
everything written so far, everyone arriving meanwhile waits for the next one. Same guarantee
(an append only returns once it's on disk), but concurrent writers share fsyncs:

| `sync=always`, 256 byte records | before | group commit |
|---|---|---|
| 32 goroutines appending to one log | ~450 µs/append | ~45 µs/append (~10x) |
| 1 goroutine | ~500 µs | ~500 µs (nothing to batch) |

**fsync failure.** If an fsync ever fails the log refuses all further writes. After a failed
fsync Linux may already have dropped the dirty pages, so retrying and reporting success could
lie about data that's gone (postgres learned this in 2018, "fsyncgate"). Tested with an
injected `EIO`.

**Consumers.** `Subscribe` with `from_offset` reads the subject's log from there and then
switches to live. Catching up happens without any lock; at the end the reader takes the
broker's write lock (every publish holds the read lock while it writes and delivers) and checks
again, so the switch to live has no gap and no duplicate. With a consumer `group` and no
offset it starts where the group last acked. `Ack` stores the group's position by writing a temp
file, fsyncing it, renaming it over the old one and fsyncing the directory, so a crash leaves the
old value or the new one, never half a file. Process, then ack: that's **at-least-once**.

```
minibroker -data-dir ./data -sync always
mbctl pub orders.created "order 1"           # -> published at offset 0
mbctl -from 0 sub orders.created             # everything from offset 0, then live
mbctl -group billing sub orders.created      # resumes after the group's last ack
```

**High watermark.** A record is in the log as soon as it's written, but subscribers only get it
once it's *committed*: below the subject's high watermark, which is "fsynced" with `sync=always`
(and with `-acks all` also "on every connected follower", see [acks=all](#acksall)). Until then it
waits in a small per-subject queue (past 4096 records it's read back from disk instead), and when
the watermark moves everything it passed goes out in offset order. Catch-up reads (`-from`) stop
at the watermark too. Without this, a subscriber could act on a message that a power cut then
takes back, a "dirty read". Kafka does the same, consumers only see up to the high watermark.

Publishers still never wait for slow subscribers (delivery stays a non-blocking send), and the
publisher's ack time doesn't change, it was already waiting for the fsync. What changes is when
subscribers see a message, one publish at a time, 256 bytes:

| | before | with the watermark |
|---|---|---|
| `sync=interval` | ~6 µs | ~6 µs (nothing to wait for) |
| `sync=always` | ~35 µs (before the fsync!) | ~130 µs (after the fsync) |
| `-acks all` (leader subscriber, grpc publish) | ~120 µs (before the follower had it) | ~270 µs (after the follower confirmed) |

The fsync here was ~120 µs (a faster disk than the table further up), so with `sync=always`
subscribers now wait about one fsync longer. That's the price of never reading something that
can still disappear.

**What's guaranteed and how it's tested**

| guarantee | test |
|---|---|
| with `sync=always`, an acknowledged publish survives `kill -9` of the broker | `e2e/TestKill9KeepsAckedMessages` builds the real binary, kills it mid-publish from 4 goroutines, restarts, reads everything back |
| an acknowledged append survives `kill -9` of the writing process | `commitlog/TestCrashRecovery` (child process, killed at random points, 3 rounds) |
| a torn tail (partial header, partial payload, garbage) is truncated and appends continue cleanly | `TestTornTailIsTruncated` |
| a flipped bit is detected (truncated at the tail, `ErrCorrupt` in a sealed segment) | `TestCorruptLastRecordIsTruncated`, `TestCorruptSealedSegmentFailsRead` |
| `sync=always` never returns before its record is durable, also under group commit | `TestGroupCommitConcurrent` |
| a failed fsync stops all writes | `TestFsyncFailureStopsWrites` |
| subscribing from an offset while publishers keep going: every offset exactly once, in order | `TestSubscribeFromNoGapsNoDupes` |
| live subscribers see a subject's offsets in order with concurrent publishers | `TestLiveOffsetsInOrder` |
| nobody gets a record before its fsync finished, live or catching up | `TestNothingDeliveredBeforeFsync` (fsync held up on purpose) |
| a record whose fsync failed is never delivered | `TestFailedFsyncNeverDelivered` |
| under load with random fsync times: every subscriber gets every offset once, in order, never one that isn't durable yet | `TestWatermarkUnderLoad` |
| more than 4096 held-back records still come out in order (read back from disk) | `TestCommitLimitHoldsBack` |
| un-acked messages come back to the group after a reconnect | `server/TestConsumerGroupResumesAfterLastAck` |
| subjects can't escape the data dir (`../../etc`) | `TestBadSubjectsRejected` |

**Limits, honestly:**
- `kill -9` can't produce a torn write (each record is a single `write`), only a power cut or
  kernel crash can. That path is tested by writing torn data directly, not by pulling a plug.
- On its own a broker is a single copy: a dead disk is lost data. See [Replication](#replication).
- There's no watermark checkpoint file: after a restart everything in the log counts as
  committed, including records written just before a crash whose publish was never acked (with
  `-acks all`, ones the follower never got). Kafka checkpoints the high watermark for this.
- Offsets work on exact subjects. Wildcard subscriptions are live (plus the in-memory replay).
- Every `Ack` is an fsync. Real systems batch commits (e.g. every second), trading a few
  redeliveries after a crash for throughput.
- The index is dense (4 bytes per record) and read into memory. Kafka uses a sparse,
  mmapped index instead.

## Replication

A broker started with `-follow <leader>` is a read-only follower: it copies the leader's subject logs,
record by record, with the **same offsets and timestamps**, so its segment files end up byte-for-byte
identical to the leader's. One leader, any number of followers, failover is manual.

```
                 Publish                    leader (epoch 2)                       follower
  client ─────────────────────────►  ┌───────────────────────┐   Replicate(topic, from, epoch)   ┌──────────────────┐
         ◄───────── ack ───────────  │ commit log per subject │ ─────── records, in order ──────► │ WriteAtOffset    │
           (acks=all: only once       │                        │                                  │ (same offsets)   │
            every follower has it)    │ acks tracker           │ ◄── ReportOffset(durable next) ── │ reporter / topic │
                                      │                        │ ◄── FollowerSession (held open) ─ │                  │
                                      │                        │ ◄── ListLogs every 2s ─────────── │ discovery + lag  │
                                      └───────────────────────┘                                  └──────────────────┘
                                        data/epoch: "2 leader"                                     data/epoch: "2 follower"
```

```
minibroker -data-dir ./leader                                        # leader on :50051
minibroker -addr :50052 -data-dir ./follower -follow localhost:50051 # follower, copies every subject
mbctl -addr localhost:50052 -from 0 sub orders.created               # read from the follower
```

- **No holes.** The leader's `Replicate` stream sends a subject from the follower's offset on, catch-up
  from disk then live. Live delivery drops messages for a slow reader, so after every live message the
  leader also sends whatever else is already in the log (`TestReplicateStreamHasNoGaps` runs with a
  1-message buffer: ~1980 of 2000 live messages dropped, all filled from disk).
- **No shifted offsets.** The follower writes with `WriteAtOffset`, which refuses anything that isn't
  exactly its next offset, so a gap or a duplicate is an error, never a quietly shifted log. A follower
  that's *ahead* of the leader is refused too (the logs have diverged).
- **Resumes anywhere.** Every (re)connect starts at the follower's local next offset: restart it, kill it,
  restart the leader, it carries on (`TestFollowerResumesAfterRestart`, `TestFollowerSurvivesLeaderRestart`).
  Retries back off exponentially with full jitter, so many followers (or subjects) losing the leader at
  the same time don't all come back at the same instant.
- **Discovery.** The follower polls the leader's `ListLogs` (every 2s) and starts copying subjects it
  didn't know about. `-follow-topics a,b` limits it to a fixed list instead.
- **Read-only.** `Publish` on a follower is `FAILED_PRECONDITION` ("read-only follower of X, publish
  there"); its log may only ever get records from the leader. Reads, `-from` and consumer groups work.
- **Lag metrics** on the follower: `minibroker_follower_lag_records` (leader next offset minus local, summed),
  `_subjects_behind`, `_subjects`, `_leader_reachable`. Measured on each poll, so up to 2s old. No
  per-subject labels, same reasoning as the other metrics.

### acks=all

By default replication is asynchronous: the leader acks a publish once *it* has the record, and a
follower catches up a moment later. With `-acks all` the leader only acks once **every connected
follower** has written the record (as durably as that follower's own `-sync` makes it).

```
minibroker -data-dir ./leader -acks all -acks-timeout 5s
minibroker -addr :50052 -data-dir ./follower -follow localhost:50051 -follower-id replica-1
```

- Followers keep a `FollowerSession` stream open; that's what "connected" means, and a killed
  follower's connection drops right away. Each follower streams its position back with
  `ReportOffset` (one reporter goroutine per subject that coalesces: under load it sends the latest
  offset, not one call per record). Publishes wait on a `sync.Cond`, no polling.
- **No follower connected: the publish fails straight away** with `UNAVAILABLE`. That's choosing
  durability over availability (Kafka's `min.insync.replicas` + `NotEnoughReplicas`): if you asked for
  two copies, a silent one-copy ack would be a lie. The other choice, degrading to leader-only, keeps
  writes up during a follower outage but quietly weakens what an ack means.
- **Follower connected but slow** (or a brand new subject it hasn't discovered yet, up to 2s): the publish
  waits up to `-acks-timeout`, then fails with `DEADLINE_EXCEEDED`.
- A failed `acks=all` publish **was still written on the leader** (the error says at which offset), it
  just isn't confirmed on the followers. A client that retries can create a duplicate, the classic
  ambiguity of a lost ack; consumers should dedupe by content or an idempotency key.

Publish latency, one publish at a time over loopback grpc, 256 byte payload, leader and follower on
the same ext4 disk:

| | acks=leader | acks=all |
|---|---|---|
| `sync=interval` | ~157 µs | ~270 µs (~1.7x) |
| `sync=always` | ~440 µs | ~710 µs (~1.6x) |

The extra cost is a round trip to the follower plus, with `sync=always`, the follower's own fsync.

The [high watermark](#storage-the-commit-log) follows the same rule: with `-acks all`, subscribers
on the leader only get a record once every connected follower has written it, so a leader crash
can't take back something a consumer already acted on. Followers themselves read *past* the
watermark (`SubscribeUncommitted`), they have to: the watermark is waiting for them. With no
follower connected nothing new gets committed, so leader subscribers wait, the same choice as
failing the publish.

### Failover (manual) and epochs

There's no automatic failover. If the leader dies, a person (or a script) promotes a follower:

```
# 1. make sure the old leader is really dead (or at least not reachable by clients)
# 2. stop the follower and start it again on the same data dir with -promote
minibroker -addr :50052 -data-dir ./follower -promote
# 3. point clients (and any other followers, with -follow) at it
minibroker -addr :50053 -data-dir ./follower-2 -follow localhost:50052
```

It carries on exactly where its log ends. With `acks=all` that's at least everything the old
leader acknowledged (`e2e/TestFailover` checks it with real processes and `kill -9`).

**Epochs.** Each data dir has a tiny `epoch` file, `"<n> <role>"`, replaced atomically like the
consumer offsets. A new leader starts at epoch 1, `-promote` bumps it by one. Followers send the
highest epoch they've seen with every call and adopt the leader's if it's newer. That's for the
case that actually bites: **the old leader comes back** (a supervisor restarts it, a network
partition heals) and still thinks it's the leader.

- A leader refuses any follower that has seen a newer epoch (`FAILED_PRECONDITION`, "stale
  leader"), so a follower that was pointed back at it by mistake won't copy a forked history.
  The follower shows it in `minibroker_follower_stale_leader`.
- So with `-acks all` a stale leader has nobody to wait for and **can't acknowledge a single
  publish**. That's the fencing. With `acks=leader` it would still happily accept writes on its
  own; nothing on that node knows better. That's one more reason acks=all is the mode for data
  you care about.
- Starting a follower's data dir as a leader without `-promote` refuses to start, and so does
  starting an **old leader's data dir as a follower**: its log can end with records that were
  written but never replicated (no ack went out for them), and the new leader has since written
  different records at those offsets. Following on top would mix two histories. Real systems
  truncate the divergent tail (Kafka with its leader epoch cache, raft by comparing log terms);
  here the old leader rejoins on an **empty** data dir and copies everything again.

**What's guaranteed and how it's tested**

| guarantee | test |
|---|---|
| a follower's log has the leader's records at the same offsets, nothing missing or shifted | `TestFollowerCopiesLog`, `TestReplicateStreamHasNoGaps` (1-message buffer, ~99% of live messages dropped and refilled from disk) |
| a follower ahead of the leader is refused (diverged logs) | `TestReplicateRefusesFollowerAhead` |
| replication resumes after a follower restart, a leader restart or a dropped connection | `TestFollowerResumesAfterRestart`, `TestFollowerSurvivesLeaderRestart` |
| subjects created later are picked up | `TestFollowerDiscoversNewSubjects` |
| followers never take writes | `TestFollowerIsReadOnly` |
| with acks=all, a publish only returns once the follower has the record | `TestAcksAllWaitsForFollower` |
| with acks=all and no follower, publishes fail instead of silently keeping one copy | `TestAcksAllNoFollowerFailsFast`, `TestAcksAllFollowerGoesAway`, `TestAcksAllTimesOut` |
| **kill -9 the leader under acks=all: every acknowledged publish is on the follower**, with the same data at the same offset | `e2e/TestFailover` (real binaries, 4 publishing clients) |
| a promoted follower continues at the right offset | `e2e/TestFailover` |
| an old leader's data dir can't become a follower | `e2e/TestFailover` |
| a stale leader is fenced: followers that have seen a newer epoch refuse it, it can't ack | `TestStaleLeaderIsFenced`, `e2e/TestFailover` |
| followers adopt a newer leader epoch | `TestFollowerAdoptsLeaderEpoch` |
| with acks=all, a leader subscriber only gets records the follower already has | `TestAcksAllSubscribersSeeOnlyReplicated` |
| a record no follower confirmed is never delivered on the leader | `TestAcksAllUnconfirmedNeverDelivered` |

**Limits, honestly:**
- **No automatic failover, no consensus.** Someone has to decide the leader is dead and run
  `-promote`, and nothing stops two people promoting two followers at once (both would be epoch
  N+1). Doing it safely needs the nodes to *agree*: leader election with a majority vote, and a
  rule for which log wins. That's [raft](https://raft.github.io/), and it'd be the next step:
  terms are the same idea as these epochs, but the election makes them unique, and raft's log
  matching lets an old leader **truncate** its divergent tail instead of starting from empty.
  With only two nodes there's no majority after one dies, so a raft version needs three.
- Fencing goes through the followers. With `acks=leader`, a stale leader that clients can still
  reach will take writes that are lost when someone notices. Clients don't check epochs.
- Before a follower's first contact with a promoted leader it still has the old epoch. It adopts
  the new one within one poll (2s) or as soon as its session opens.
- "Connected" is an open grpc stream. A silent network partition only shows up once grpc
  keepalives notice, which aren't tuned here, so an acks=all publish can wait for the timeout.
- A follower's own subscribers see what's durable on *that* follower, which can be ahead of the
  leader's watermark (with several followers, one may have a record the others don't yet). Kafka
  sends the leader's high watermark along with the records; that's a small next step here.

## How it works

- Each subscriber gets its own buffered channel. Each `Subscribe` RPC runs in its own goroutine
  (grpc gives you that for free) and just reads from the channel and calls `stream.Send`.
- `Publish` never blocks. If a subscriber's buffer is full the message is dropped *for that subscriber*,
  so one slow consumer can't stall everyone else.
- If a subscriber misses `-max-drops` messages in a row it gets disconnected with `RESOURCE_EXHAUSTED`.
- When the client disconnects, the stream ctx is cancelled and the subscription is cleaned up.
- On SIGTERM: health goes to NOT_SERVING, broker closes (which ends all streams), then `GracefulStop`.

### Wildcards

Subjects are dot separated (`orders.eu.created`) and subscriptions can use NATS-style wildcards:

| pattern | matches | doesn't match |
|---|---|---|
| `orders.*` | `orders.created` | `orders.eu.created`, `orders` |
| `orders.>` | `orders.created`, `orders.eu.created` | `orders` |
| `*.created` | `orders.created`, `payments.created` | `orders.eu.created` |

`*` is exactly one token, `>` is one or more and only allowed at the end. You can't publish
to a wildcard subject. Every publish checks all wildcard patterns, which is fine for a few
of them but wouldn't scale to thousands (a trie would).

```
mbctl sub 'orders.>'
mbctl pub orders.eu.created hello
```

### Replay

Start the broker with `-replay-size N` and it keeps the last N messages per subject in a small
ring buffer. A subscriber can then ask for them when it connects:

```
minibroker -replay-size 50
mbctl -replay 10 sub 'orders.*'     # last 10 matching messages first, marked (replay), then live
```

For wildcard subscriptions the history of every matching subject gets merged in publish order.
The history snapshot and registering the subscriber happen under the broker's write lock, and
every publish holds the read lock, so a message published right while someone subscribes is
either replayed or delivered live, never both and never lost (`TestReplayNoGapsNoDupes`).

It's off by default. It's in memory only, and it's per subject, so a client publishing to lots
of random subjects grows memory with it. Replay is capped at the subscriber's buffer size.

Also has:
- logging + bearer token auth interceptors (unary and stream)
- grpc health service and reflection, so `grpcurl` works
- tests using `bufconn` (no real network needed)

In memory (no `-data-dir`) delivery is at-most-once: a message published to a subject with no subscribers is just gone. With `-data-dir` see [Storage](#storage-the-commit-log).

## Metrics

Prometheus metrics on a separate plain-http port (`-metrics-addr`, default `:9090`, empty turns it off),
so the metrics can stay internal while the grpc port is the public one:

```
curl localhost:9090/metrics | grep minibroker_
```

`minibroker_messages_published_total`, `_delivered_total`, `_dropped_total`,
`minibroker_subscribers_kicked_total` and the `minibroker_subscribers` gauge.

None of them are labelled by topic. Topic names come from clients, so labelling by topic would let any
client create unlimited time series (`orders.<uuid>` = one new series per message).

The counters live inside each topic, under the lock `Publish` already holds. My first version used shared
atomic counters and the 16-topic benchmark got ~17% slower (210 -> 246 ns/op) because every core was
writing the same cache line, moving them into the topics brought it back to ~210.

## Performance

Each topic has its own lock, the broker-wide lock is only held for reading during `Publish`
(to look the topic up). Before that it was one global mutex for everything, so publishers on
completely different topics were waiting on each other.

`go test -bench . ./internal/broker/`, 4 cores, 2 drained subscribers per topic:

| benchmark | global lock | per-topic lock |
|---|---|---|
| 16 topics, parallel publishers | ~515 ns/op | ~194 ns/op (~2.7x) |
| 1 topic, parallel publishers | ~495 ns/op | ~470 ns/op (same) |

The single-topic case doesn't improve, which makes sense, everyone still fights over the
same topic lock. Fixing that would mean something like copy-on-write subscriber lists.

(Adding replay made `Message` a bit bigger and the 16-topic number moved to ~200-220 ns/op
even with replay off. Mostly noise between runs, maybe a little real since messages are
copied into every subscriber's channel.)

## Running

```
go run ./cmd/minibroker
```

In another terminal:

```
go run ./cmd/mbctl sub chat
```

And another one:

```
go run ./cmd/mbctl pub chat hello there
go run ./cmd/mbctl topics
```

With persistence (see [Storage](#storage-the-commit-log)):

```
go run ./cmd/minibroker -data-dir ./data -sync always
go run ./cmd/mbctl pub orders.created hello
go run ./cmd/mbctl -from 0 sub orders.created
go run ./cmd/mbctl -group billing sub orders.created
```

With auth:

```
MINIBROKER_TOKEN=secret go run ./cmd/minibroker
MINIBROKER_TOKEN=secret go run ./cmd/mbctl topics
```

Or with docker (the image has both binaries):

```
docker build -t minibroker .
docker run -p 50051:50051 -p 9090:9090 minibroker -replay-size 20

# persistent, data kept in a named volume
docker run -p 50051:50051 -v mbdata:/data minibroker -data-dir /data
```

grpcurl:

```
grpcurl -plaintext -d '{"topic":"chat","data":"aGk="}' localhost:50051 minibroker.v1.Broker/Publish
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Flags: `-addr` (`:50051`), `-buffer` per-subscriber buffer (64), `-max-drops` (100), `-replay-size` (0 = off),
`-metrics-addr` (`:9090`), `-data-dir` (empty = in memory), `-sync` (`always` / `interval` / `never`),
`-segment-bytes` (16MB), `-retention-bytes` (per subject, 0 = keep all),
`-follow` (leader address, makes this broker a read-only follower), `-follow-topics` (comma separated,
empty = every subject), `-follow-tls`, `-follower-id`, `-acks` (`leader` / `all`), `-acks-timeout` (5s), `-promote` (make a follower's data dir the new leader, see [Failover](#failover-manual-and-epochs)).

`mbctl` flags: `-addr`, `-tls`, `-replay N`, `-from OFFSET`, `-group NAME`.

## Deploying

Not hosted anywhere right now. grpc needs HTTP/2 all the way through to the container, and most
free tiers terminate HTTP/2 at their proxy and talk HTTP/1.1 to you, which breaks grpc. Google
Cloud Run can pass HTTP/2 through (`--use-http2`). Its free tier covers a demo easily, but it
needs a billing account (set a budget alert).

```
gcloud run deploy minibroker \
  --source . \
  --region europe-west1 \
  --use-http2 \
  --timeout 3600 \
  --max-instances 1 \
  --allow-unauthenticated \
  --set-env-vars MINIBROKER_TOKEN=<something random> \
  --args="-metrics-addr="
```

Things that matter here:

- `--use-http2` makes Cloud Run send plain HTTP/2 (h2c) to the container, which is what the grpc
  server speaks. Without it you get connection errors that look unrelated.
- it reads `PORT` (Cloud Run sets 8080), so no `-addr` needed.
- `--timeout 3600`: Cloud Run cuts any request after the timeout, and a `Subscribe` stream is one
  long request. Default is 5 min, max is 60, so subscribers have to reconnect at least hourly.
- `--max-instances 1`: one broker owns the data, two instances would be two separate brokers.
- Cloud Run's filesystem is in memory and gone on restart, so `-data-dir` there needs a mounted
  volume (Cloud Storage FUSE is slow for fsync-heavy logs, a VM with a real disk suits this better).
  (And scaling to zero loses the replay buffer, fine for a demo.)
- Cloud Run only exposes one port, so the metrics server is turned off with `-metrics-addr=`.
- set `MINIBROKER_TOKEN`, it's public otherwise.

Then from your machine (TLS is done by Cloud Run):

```
export MINIBROKER_TOKEN=<same token>
go run ./cmd/mbctl -tls -addr minibroker-xxxxx.a.run.app:443 sub 'orders.>'
go run ./cmd/mbctl -tls -addr minibroker-xxxxx.a.run.app:443 pub orders.created hello
```

## Regenerating the proto code

Generated code is committed so you don't need protoc just to build. If you change `proto/broker.proto`
you need `protoc` itself (e.g. `apt install protobuf-compiler` / `brew install protobuf`) plus the two go plugins:

```
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
make proto
```

## Tests

```
make test                                              # everything, with -race
go test -run Crash -v ./internal/commitlog/             # kill -9 a writer, check every acked record
go test -v ./e2e/                                       # build the broker, kill -9 it mid-publish,
                                                        # kill -9 a leader under acks=all and fail over
go test -run xxx -bench . ./internal/commitlog/         # fsync policies, group commit
```

## Maybe later

- raft: leader election by majority and log truncation instead of manual `-promote`

- send the leader's watermark to followers, so their subscribers see the same committed point
- checkpoint the watermark to disk
- sparse, mmapped index instead of a dense in-memory one
- batch consumer acks
- a trie for wildcard subscriptions instead of checking every pattern on each publish
- copy-on-write subscriber lists so a single hot topic scales across cores

