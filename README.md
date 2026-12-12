# Mini-Kafka

A from-scratch Go project for learning distributed messaging. Mini-Kafka splits topics into ordered partitions stored by independent broker processes. A controller manages partition ownership; producers and consumers communicate directly with the owning brokers over HTTP/JSON.

**Current status:** distribution, partition ordering, disk persistence, and pull-based partition replication are implemented, with CLI inspection and repeatable failure experiments. Brokers persist records by default and recover their local partitions at startup. Partition leader election is available as a controller option. The controller supports consumer groups with in-memory offsets. This project uses its own protocol and is not compatible with Apache Kafka clients.

## Requirements

- Go **1.27 or newer**, as specified in [go.mod](go.mod).
- A POSIX shell for the automated demo; the examples below use macOS/Linux shell syntax.
- Permission to start local processes and bind loopback ports.

The application uses the Go standard library. No Docker, Kafka installation, or external Go dependencies are required.

## Quick start: run the distributed demo

From the repository root:

```sh
./scripts/demo.sh
```

The script builds temporary binaries and launches one controller and three broker **OS processes**, each on its own port. The demo explicitly uses `--in-memory` to demonstrate data loss after a broker crash. A Go experiment runner injects faults through local HTTP proxies, checks the results, and shuts down its child processes on completion or interruption. Ports are selected automatically.

Watch the printed process IDs, partition ownership tables, record offsets, and assertions. Expected failed requests are part of the experiment. A successful run ends with:

```text
PASS: all six scenarios and cleanup complete.
```

The runner prints a directory containing retained logs and a transcript. See the [experiment guide](docs/demo.md) for the full procedure and expected results.

## Run and inspect a cluster manually

Run all commands from the repository root. Build the CLI once:

```sh
go build -o /tmp/minikafka ./cmd/minikafka
```

Use four terminals for the servers. Start the controller first, then wait for each server's `ready` message. Ports 9090-9093 must be available. If they are occupied, choose unused ports and update the corresponding `--listen`, `--advertise`, and `--controller` addresses throughout the examples.

**Terminal 1: controller**

```sh
/tmp/minikafka controller --listen 127.0.0.1:9090
```

**Terminals 2, 3, and 4: one broker per terminal**

```sh
# Terminal 2
/tmp/minikafka broker --id 1 --listen 127.0.0.1:9091 --advertise 127.0.0.1:9091 --controller 127.0.0.1:9090
```

```sh
# Terminal 3
/tmp/minikafka broker --id 2 --listen 127.0.0.1:9092 --advertise 127.0.0.1:9092 --controller 127.0.0.1:9090
```

```sh
# Terminal 4
/tmp/minikafka broker --id 3 --listen 127.0.0.1:9093 --advertise 127.0.0.1:9093 --controller 127.0.0.1:9090
```

In a **fifth terminal**, create a topic after all brokers are ready:

```sh
/tmp/minikafka topic create orders --partitions 6 --controller 127.0.0.1:9090
/tmp/minikafka describe --controller 127.0.0.1:9090
```

Broker 1 should own partitions 0 and 3, broker 2 partitions 1 and 4, and broker 3 partitions 2 and 5. With a fresh data directory, each initially has a log-end offset (LEO) of 0: the offset of its next append.

To assign two brokers to each partition of a new topic, run:

```sh
/tmp/minikafka topic create payments --partitions 3 --replication-factor 2 --controller 127.0.0.1:9090
```

The replication factor defaults to 1. For new placements, it cannot exceed the number of online brokers. With brokers 1, 2, and 3 online and a replication factor of 2, the replica lists are [1,2], [2,3], and [3,1]. The first broker in each list is the leader.

Brokers cache the controller’s placement and keep separate logs for their assigned replicas. Only the leader accepts writes. A write sent to a follower returns HTTP 409 (not_leader) before appending. The storage inspector can read any local replica.

Each follower fetches from its own log-end offset and preserves the leader’s offsets, timestamps, keys, and values. With the default acks=1, the leader acknowledges a write as soon as it appends locally, so followers may still be catching up.
Produce two records with the same key and read them back:

```sh
/tmp/minikafka produce orders --key order-42 --value created --controller 127.0.0.1:9090
/tmp/minikafka produce orders --key order-42 --value paid --controller 127.0.0.1:9090
/tmp/minikafka consume orders --controller 127.0.0.1:9090
```

Both records should have the same partition and offsets 0 and 1. Keys select stable partitions while the partition count stays fixed. Reading records does not remove them.

Send more data and inspect broker-local storage:

```sh
/tmp/minikafka produce-bulk orders --count 12 --keys 6 --controller 127.0.0.1:9090
/tmp/minikafka describe --controller 127.0.0.1:9090
/tmp/minikafka dump --broker 1 --controller 127.0.0.1:9090
/tmp/minikafka consume orders --partition 0 --from 0 --controller 127.0.0.1:9090
```

`describe` lists the leader, its LEO, its high watermark (HW), and the assigned replicas. `dump` shows records stored on one broker. Record tables contain `TOPIC`, `PARTITION`, `BROKER`, `OFFSET`, `KEY`, and `VALUE`. Offsets start at zero independently in each partition. Add `--timestamps` to `consume` or `dump` to inspect stored wall-clock timestamps.

To watch new records as they arrive:

```sh
/tmp/minikafka consume orders --follow --from 0 --controller 127.0.0.1:9090
```

Produce another record from a separate client terminal. Stop the consumer and each server with Ctrl-C. Restarting a persistent broker with the same ID, data directory, and advertised address restores its local partitions and records. See the restart procedure below for the controller's in-memory state.

Commands accept `--help`; network requests accept a positive `--timeout` (normally `5s`). One-shot consumption reads to each partition's independently captured startup HW; it is not an atomic cluster-wide snapshot. A partial failure can print healthy records and still exit nonzero.

## Consumer groups

With the controller and a broker running, create a topic with one partition:

```sh
/tmp/minikafka topic create group-demo --partitions 1
```

Run this command in two terminals. Both consumers join `workers` on `group-demo`:

```sh
/tmp/minikafka consume group-demo --follow --group workers
```

Produce a record with `/tmp/minikafka produce group-demo --value first`. One terminal prints the record. Stop that consumer, allow 15 seconds for its membership to expire, then run `/tmp/minikafka produce group-demo --value second`. The remaining consumer takes the partition and continues from the group's committed offset.

Each group subscribes to one topic. The controller assigns partitions round-robin across live members. Members call `POST /groups/sync` to renew their membership and obtain assignments and offsets. The CLI calls `POST /groups/commit` after successfully writing each record. The commit stores the next offset and requires the current generation and partition owner. If the consumer stops after printing a record but before the commit, that record can be printed again. New groups start at offset zero. Group mode requires `--follow` and selects partitions and offsets itself.

The controller retains offsets while a group has no members. Restarting the controller clears them along with group membership and topic metadata.

## Consumer visibility and the high watermark

The leader tracks each assigned follower’s reported log-end offset. A follower requesting offset 256 confirms it has appended offsets 0 through 255. The leader advances the partition’s high watermark to the minimum LEO among its in-sync replicas (ISR), including itself. On assignment or restart, each follower gets one timeout window to report fresh progress. During that window, a follower with no report contributes zero.

The broker flag `--replica-lag-time-max` sets the timeout and defaults to `30s`. The leader removes a follower from ISR if it goes that long without a valid fetch or without catching up to a log end the leader observed during replication. A removed follower can still fetch and rejoin after catching up through at least the current HW. The leader’s `GET /state` response includes the current `isr` list for each partition it leads.

Set `--min-in-sync-replicas` on the brokers to require a minimum ISR size before the high watermark can advance. It defaults to 1, counts the leader, and is capped at the partition's replication factor. Below the minimum, consumers can still read the previously committed prefix while newer appends wait for replication.

Use `produce --acks=all` or `produce-bulk --acks=all` to wait until the high watermark passes each record's offset and the ISR meets the minimum. The default `--acks=1` acknowledges the local append. For `acks=all`, a write that starts below the minimum is rejected before append with `not_enough_replicas`. If ISR falls below the minimum after append, the producer waits for recovery until its request deadline, subject to a 20-second broker wait limit. A timeout can leave the record appended, and an explicit retry may create a duplicate.

Consumer `GET /fetch` returns records below HW and reports both `highWatermark` and `logEndOffset`. With LEO 1000 and HW 256, a poll at offset 256 returns an empty batch and keeps its position. Replication uses `GET /replica-fetch` with the assigned `followerId` and reads through the physical LEO. The CLI `dump` and dashboard inspector use `GET /local-fetch` to show local records, including pending ones. Consumer and inspection reads never acknowledge replication progress.

Run `go test ./internal/experiment -run '^TestHighWatermarkWithSlowFollower$' -count=1` to hold one follower at 256 and append through offset 999. The test checks that the consumer receives the remaining 744 records once the slow follower times out, and that the follower rejoins after catching up.

## Verify replication across three brokers

On the three-broker cluster above, create a fresh single-partition topic and produce 1,000 records. The leader assigns offsets 0 through 999.

```sh
/tmp/minikafka topic create replica-check --partitions 1 --replication-factor 3
/tmp/minikafka produce-bulk replica-check --count 1000
```

Capture each broker’s local records. The filter selects the test partition and keeps the offset, key, value, and timestamp. Run this block again if a follower is still catching up.

```sh
replica_dir=$(mktemp -d)
for id in 1 2 3; do
  /tmp/minikafka dump --broker "$id" --timestamps |
    awk -F '\t' '$1 == "\"replica-check\"" && $2 == 0' |
    cut -f4-7 > "$replica_dir/$id"
done
test "$(wc -l < "$replica_dir/1")" -eq 1000 &&
  cmp "$replica_dir/1" "$replica_dir/2" &&
  cmp "$replica_dir/1" "$replica_dir/3" &&
  echo "All three replicas contain identical records at all 1,000 offsets."
```

The automated equivalent also stops and restarts a persistent follower during production. Run it with `go test ./internal/experiment -run '^TestPullReplication$' -count=1`.

## Disk storage and restart

CLI brokers use `--data-dir ./data` by default, relative to the working directory. Set `--data-dir /path/to/storage` to choose a different root, or `--in-memory` for temporary storage. These two flags cannot be combined. In-process `Broker` zero values and `NewWithClock` still use memory; `NewPersistentWithClock` opens disk storage.

Each local partition copy has one file:

```text
<data-dir>/broker-<id>/v1.<base32-topic>/<partition>.log
data/broker-1/v1.n5zgizlsom/0.log  # topic "orders", partition 0
```

Topic directories use a `v1.` prefix followed by lowercase, unpadded Base32. Startup rejects directories from the earlier experimental Base64 layout and leaves their files intact. Keep one broker process per broker directory. Newly created directories have mode `0700` and files have mode `0600`.

Files contain one JSON record per newline, including offset, timestamp, key, and value. Every append writes the complete record before publishing to the in-memory `records []Record` read cache and acknowledging success. Reads use this cache, and the LEO includes all successfully written records. An acknowledgment means the OS accepted the write; it does not confirm durable storage. Record flushing during normal operation and shutdown is left to the OS, with no per-append, background, or close-time sync. An OS crash or power failure can lose acknowledged records, and there is no application-controlled maximum loss window. Startup/recovery and new directory entries are still explicitly synced.

At startup the broker discovers all saved local partitions, replays records into the cache, and resumes offsets before listening or registering. Empty partitions are recovered too. An unterminated final line is truncated and the repair synced. Malformed complete records, missing fields, nonsequential offsets, and invalid storage paths fail startup. Keep unrelated files outside the broker directory.

Persistent brokers write changed leader high watermarks to `hw.checkpoint` in the broker directory every five seconds and on orderly shutdown. In fixed-leader mode, a replicated partition exposes its checkpointed prefix after a crash once the controller confirms leadership. New follower reports can then advance visibility through records committed since the last checkpoint. Existing data directories without a checkpoint start replicated partitions at HW zero. A corrupt checkpoint or a watermark beyond the recovered log end fails startup. The checkpoint file is synced independently of record data files.

If a broker alone restarts while its controller stays running, restart it with the same ID, data directory, and advertised address. After registration, the broker refreshes its cached placements from the controller before reporting ready. Recovered logs accept writes only after confirmation of local leadership. For example, stop broker 1 above and rerun its original command; `dump --broker 1` should show the saved records and new appends continue at the previous LEO.

For fixed-leader topics, if the controller also restarts, restart brokers with the same IDs to register fresh heartbeat sessions. Recreate the topics with their original partition counts and replication factors after all brokers are online. Stop all brokers holding old assignments before rebuilding the controller with different placement. Upgrade the controller and brokers together to use heartbeat sessions. For standalone consumption, supply a position with `--from`. Consumer groups start from offset zero after a controller restart.

## Broker heartbeats

After registration, each broker sends a heartbeat to the controller every second. The controller considers a broker offline after five seconds without a valid heartbeat. A heartbeat from the current session restores online status. Re-registering the broker creates a new session, so delayed heartbeats from a previous process cannot refresh it.

Read broker status at `GET /brokers/status` on the controller, for example `curl http://127.0.0.1:9090/brokers/status`. Offline brokers remain in cluster metadata. They are excluded when reserving placement for a new topic, while existing partitions and retries of reserved placements retain their original assignments.

## Partition leader election

Start the controller with `--leader-election` to enable failover for new topics. Upgrade the controller and brokers together. A partition leader renews a short serving lease and submits high-watermark advances to the controller. Consumer visibility and `acks=all` use the approved watermark. A leader whose lease expires refuses writes, even if clients can still reach it.

After a heartbeat timeout and the old lease's hold period, the controller can promote an online assigned replica. Its current session must prove a matching log prefix through the approved watermark. With no eligible replica, the partition stays unavailable. Promotion increments the leader epoch, discards uncommitted tails, and rebuilds divergent follower copies from the replacement leader.

Election recovery assumes the controller stays running. It stores leases and approved watermarks in memory. Preserve the broker data directories if the controller loses its state, and recover that state before recreating election-enabled topics. A leader-only acknowledgment can still precede commitment.

A failed or partial write leaves the cache unchanged and blocks further appends to that log until reopening. A complete record can nevertheless survive on disk, so a `storage_error` response from produce has an uncertain outcome. The CLI reports this and does not retry automatically; an explicit retry may duplicate a record. Delayed OS writeback errors may surface later and cannot reliably be reported through the original produce response. Orderly shutdown drains HTTP requests and closes partition files; closing a file does not guarantee pending writes have reached durable storage.

## Architecture and code map

```text
                 Controller :9090
              registry and ownership
                /      |      \
           Broker 1 Broker 2 Broker 3
             :9091    :9092    :9093
              P0,3     P1,4     P2,5
                ^       ^       ^
                +--- Clients ---+
             direct produce / fetch
          (metadata from the controller)
```

Each broker owns a private append-only log for each assigned partition, backed by a `.log` file by default and an in-memory read cache. The controller handles metadata and assignment, not record traffic. Core broker, controller, and client logic depends on interfaces; HTTP adapters live in transport.

| Location | Responsibility |
| --- | --- |
| [internal/broker](internal/broker) | Records, append-only logs, partition identity, ownership checks, and state snapshots |
| [internal/controller](internal/controller) | Broker registration, topic creation, partition placement, metadata, and group coordination |
| [internal/client](internal/client) | Key partitioning, producer routing, consumer positions, and polling |
| [internal/protocol](internal/protocol) | Shared JSON request/response types and error codes |
| [internal/transport](internal/transport) | HTTP servers/clients, fault proxies, and the experimental browser dashboard |
| [cmd/minikafka](cmd/minikafka) | CLI commands, process lifecycle, and inspection output |
| [internal/experiment](internal/experiment) | Multi-process orchestration and failure assertions, launched through [cmd/minikafka-demo](cmd/minikafka-demo) |
| [scripts/demo.sh](scripts/demo.sh) | Builds and launches the automated experiment |

For a first code review, read:

1. [The log](internal/broker/log.go) and [its tests](internal/broker/log_test.go): append order, copied reads, and concurrency.
2. [The broker](internal/broker/broker.go) and [controller](internal/controller/controller.go): local storage versus cluster metadata and assignment.
3. [The HTTP server adapters](internal/transport/server.go): how network requests reach the core types.
4. [The producer](internal/client/producer.go) and [consumer](internal/client/consumer.go): routing, positions, ordering, and partial failures.
5. [The CLI](cmd/minikafka/main.go) and [experiment scenarios](internal/experiment/scenarios.go): how to operate and exercise the whole system.

Tests sit beside implementations as `*_test.go`. The [technical breakdown](breakdown.md) explains the algorithms, interfaces, and design decisions in more detail.

## Failures and current guarantees

The automated demo runs six scenarios:

| Scenario | What to observe |
| --- | --- |
| Healthy distribution | Six partitions on three brokers; ordered offsets and rejection of unowned partitions |
| Network delay | Selected fetches delayed by 1 second exceed the 250 ms client deadline; healthy partitions remain usable |
| Connection failure | A connection closes before forwarding a produce; other brokers continue operating |
| Lost response | An append succeeds but its reply is dropped; the client reports an unknown outcome without retrying |
| Broker crash/restart | A real broker process receives `SIGKILL`; healthy partitions continue, and explicit restart/reassignment exposes lost data |
| Clock disagreement | Simulated record clocks disagree or move backward while partition offsets remain ordered |

The shell script launches the memory-mode experiments; Go code injects network faults and controls process crashes. Separate persistence tests verify record recovery after `SIGKILL` and orderly shutdown. A process crash leaves the OS page cache alive, so these tests do not simulate power loss. Clock simulation changes record timestamps, not the OS clock or timeout timers.

An assigned follower pulls up to 128 records per fetch, immediately requesting the next batch while behind in fixed-leader mode. It polls again after 100 ms when caught up or after a failed fetch. A persistent follower resumes from its recovered log-end offset. In fixed-leader mode, a leader outage pauses production and replication for that partition. Clearing a network fault allows subsequent requests to succeed. A persistent broker recovers its saved records; an in-memory broker cannot. The controller is also a single in-memory process.

Ordering exists only within a partition. There is no global record order, and timestamps do not establish one. Standalone consumer positions are local. Consumer groups store committed offsets in the controller's memory. A lost response may hide a successful append, so retrying a produce manually can create duplicates. Exactly-once delivery is not promised.

### Interactive web playground

```sh
go run ./cmd/minikafka dashboard --playground
```

Open `http://127.0.0.1:8080` and select **Start traffic**. The player starts a dedicated three-broker cluster with one replicated partition. Choose **Cut link** on a follower to see records accumulate while waiting for commit. Select **Heal link** to watch the backlog drain while sends continue. You can also **Stop broker** and **Restart broker**, one fault at a time. Broker restarts use the playground's temporary disk storage.

Select a timeline event or move the slider to see the four stage counts at that moment. **Produced** counts send attempts, including rejected and unknown outcomes. **Logged** and **Committed** come from the leader. **Consumed** counts deliveries to the playground consumer. During a leader outage the chart leaves a gap and keeps the last observed counts labeled with their observation time.

The player retains about ten minutes of chart history. Stop the dashboard to end the playground and remove its temporary cluster data. For an existing cluster, run `dashboard --controller ADDR` to use the topic, producer, consumer, and record inspector.

## Build and test

```sh
go build ./...
go test ./...
go test -race ./...
go vet ./...
```

The default tests include real HTTP requests and separate-process failure scenarios. The race suite also builds race-instrumented child binaries. For a shorter run:

```sh
go test -short ./...
```

Short mode skips subprocess scenarios but still needs local sockets for HTTP tests. If an environment blocks the default Go caches, set `GOCACHE` and `GOMODCACHE` to writable temporary directories. Tests and demos require permission to bind loopback ports. Race detection checks exercised memory access; the integration assertions check distributed behavior.

## Further documentation

- [Technical breakdown](breakdown.md): concepts, implementation details, protocol, and source/test reading guide.
- [Experiment guide](docs/demo.md): fault controls, expected observations, and recovery limitations.
- [Project plan](PLAN.md): learning roadmap and later failover and consumer-group work.
- [Progress report](output/pdf/mini-kafka-progress-report.pdf) and [editable source](docs/progress-report.md): the October 31 checkpoint; the screen-recording link is pending.
- [Diagram sources](docs/diagrams): editable Graphviz DOT diagrams; rendering is optional.
