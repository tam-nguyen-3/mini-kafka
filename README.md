# Mini-Kafka

A from-scratch Go project for learning distributed messaging. Mini-Kafka splits topics into ordered partitions stored by independent broker processes. A controller manages partition ownership; producers and consumers communicate directly with the owning brokers over HTTP/JSON.

## Requirements

- Go **1.27 or newer**, as specified in [go.mod](go.mod).
- A POSIX shell for the automated demo; the examples below use macOS/Linux shell syntax.
- Permission to start local processes and bind loopback ports.

The application uses the Go standard library. No Docker, Kafka installation, or external Go dependencies are required.

## How it works

(example: 3 brokers, 1 controller, 1 topic, 6 partitions, RF=2)

```text
Control requests
  Clients    -- create topics, read metadata --------> Controller :9090
  Brokers    -- register, heartbeat, read metadata --> Controller
  Controller -- assign partition replicas -----------> Brokers
  Brokers    -- sync leadership (election enabled) --> Controller

Initial placement (six partitions, replication factor 2)
                 Broker 1 :9091   Broker 2 :9092   Broker 3 :9093
  Leader for     P0, P3           P1, P4           P2, P5
  Follower for   P2, P5           P0, P3           P1, P4

Record requests for P0
  Clients -- produce / fetch --> Broker 1 <-- replica pull -- Broker 2
                                 (leader)                     (follower)
```

The controller tracks brokers and assigns a leader and replicas for each partition. Producers use that metadata to send records directly to the partition leader. A key selects the same partition while the partition count stays fixed, and offsets define record order within that partition.

Each broker stores its replicas in append-only logs. Followers pull records from the leader, and consumers read the committed prefix of each log. Brokers use disk storage by default and replay their logs when they restart.

Mini-Kafka uses its own HTTP/JSON protocol. The controller keeps metadata in memory, and each consumer tracks its own offsets. Optional partition leader election can promote an eligible replica while the controller is running.

## Run a cluster by hand

Start your own brokers, produce and consume records, compare replicas, and see what survives a restart. For each new broker you wish to add to the system, start a new terminal session with a different port. The example below uses 3 brokers, 1 controller, and 1 terminal session for CLI commands. 

### Start the cluster

From the repository root, build the CLI into a fresh working directory. Copy the printed `cd` command into each terminal you use for this walkthrough. The brokers will create their `data/` directory there.

```sh
cluster_dir=$(mktemp -d /tmp/minikafka-cluster.XXXXXX)
go build -o "$cluster_dir/minikafka" ./cmd/minikafka
printf 'cd %s\n' "$cluster_dir"
```
**Controller**

```sh
./minikafka controller --listen 127.0.0.1:9090
```

**Broker 1**

```sh
./minikafka broker --id 1 --listen 127.0.0.1:9091 \
  --advertise 127.0.0.1:9091 --controller 127.0.0.1:9090
```

**Broker 2**

```sh
./minikafka broker --id 2 --listen 127.0.0.1:9092 \
  --advertise 127.0.0.1:9092 --controller 127.0.0.1:9090
```

**Broker 3**

```sh
./minikafka broker --id 3 --listen 127.0.0.1:9093 \
  --advertise 127.0.0.1:9093 --controller 127.0.0.1:9090
```


## Produce, consume, and inspect

In the client terminal, create a six-partition topic and inspect its placement. With broker IDs 1, 2, and 3 online, broker 1 leads partitions 0 and 3, broker 2 leads 1 and 4, and broker 3 leads 2 and 5.

```sh
./minikafka topic create orders --partitions 6
./minikafka describe
```

Produce two records with the same key, then consume them. On the fresh topic, both records should appear in one partition at offsets 0 and 1.

```sh
./minikafka produce orders --key order-42 --value created
./minikafka produce orders --key order-42 --value paid
./minikafka consume orders
```

The producer hashes a nonempty key to choose a partition and uses round robin for empty keys. Each partition starts at offset 0. Reading a record leaves it available for later reads.

```sh
./minikafka produce-bulk orders --count 12 --keys 6
./minikafka describe
./minikafka dump --broker 1 --timestamps
./minikafka consume orders --partition 0 --from 0
```

`describe` shows each partition's leader, replicas, log-end offset, and high watermark. `dump` shows records stored on one broker, including pending records. Use `--timestamps` with `consume` or `dump` to see when the leader logged each record. Offsets determine order within a partition even when timestamps disagree.

Use `./minikafka consume orders --follow --from 0` in another terminal to watch new records arrive. A one-shot consume stops at each partition's starting high watermark. It can print records from healthy partitions and still report a failure for another partition. Apply `--from` when restarting a consumer to resume at a known offset.

### Verify replication

Each partition gets one replica by default. For new topics, the replication factor can be at most the number of online brokers. The controller places replicas across brokers and selects the first assigned broker as the initial leader. For example, three partitions at replication factor 2 receive these assignments.

| Partition | Leader | Follower |
| --- | --- | --- |
| 0 | Broker 1 | Broker 2 |
| 1 | Broker 2 | Broker 3 |
| 2 | Broker 3 | Broker 1 |

Create a fresh topic with one partition and three replicas. Produce 1,000 records so that each broker should eventually hold offsets 0 through 999.

```sh
./minikafka topic create replica-check --partitions 1 --replication-factor 3
./minikafka produce-bulk replica-check --count 1000
```

Compare the offset, key, value, and timestamp columns of the records stored on each broker. If a follower is still catching up, give it a moment and run the comparison again.

```sh
replica_dir=$(mktemp -d)
for id in 1 2 3; do
  ./minikafka dump --broker "$id" --timestamps |
    awk -F '\t' '$1 == "\"replica-check\"" && $2 == 0' |
    cut -f4-7 > "$replica_dir/$id"
done

test "$(wc -l < "$replica_dir/1")" -eq 1000 &&
  cmp "$replica_dir/1" "$replica_dir/2" &&
  cmp "$replica_dir/1" "$replica_dir/3" &&
  echo "All three replicas match at all 1,000 offsets."
```

#### Record visibility and acknowledgments

A partition's **log-end offset** (LEO) is the offset of its next append. A follower fetches from its own LEO and preserves the leader's offsets, timestamps, keys, and values. A request starting at offset 256 tells the leader that the follower has appended offsets 0 through 255.

The **high watermark** is the first offset outside the committed prefix. The leader uses the lowest LEO among its in-sync replicas, including itself, to advance it. A consumer at offset 256 with a high watermark of 256 waits there even if the leader has appended 1,000 records. A local dump can already show those pending records.

A follower can leave the **in-sync replica set** (ISR) when it stops fetching or falls behind for longer than `--replica-lag-time-max`, which defaults to 30 seconds. A follower that catches up through the current high watermark can rejoin. Use `--min-in-sync-replicas` to set the minimum set size needed for the high watermark to advance. It defaults to 1, counts the leader, and is capped at the replication factor.

| Producer flag | When the broker acknowledges |
| --- | --- |
| `--acks=1` (default) | The leader has appended the record to its local log. |
| `--acks=all` | The record's offset is below the high watermark and the minimum ISR size is met. |

With `--acks=all`, a request that starts below the minimum ISR is rejected before append. If the ISR shrinks after append, the broker waits for recovery until the request deadline, subject to a 20-second broker wait limit. A timeout can leave a record in the log. Retrying that write can create a duplicate.

From the repository root, run the replication tests to exercise a persistent follower restart and a follower held behind the leader.

```sh
go test ./internal/experiment -run '^(TestPullReplication|TestHighWatermarkWithSlowFollower)$' -count=1
```

### Restart a broker

Stop broker 2 with Ctrl-C and keep the controller running. Broker 1 still leads `replica-check`, so you can append a record while its follower is offline.

```sh
./minikafka produce replica-check --value during-restart
```

Start broker 2 again using its original command and the same working directory. It reloads its log from disk and fetches the records it missed. Once it reports `ready`, inspect its replica.

```sh
./minikafka dump --broker 2 --timestamps
```

Repeat the dump until it includes `during-restart` at offset 1000.

#### What survives a restart

Each broker keeps a separate log for each replica under `<data-dir>/broker-<id>/v1.<base32-topic>/<partition>.log` and rebuilds its read cache from those files on startup. Set `--data-dir` to choose a different storage root or `--in-memory` to keep records only for the lifetime of the process.

The broker appends newline-delimited JSON records and leaves normal record flushing to the OS. An acknowledgment may precede the disk flush, so an OS crash or power loss can lose acknowledged records. A failed write can leave a complete record on disk, which can make its outcome uncertain.

Recovery truncates an incomplete final line. Invalid complete records or nonsequential offsets stop startup. Persistent brokers also checkpoint leader high watermarks about every five seconds and at orderly shutdown. In fixed-leader mode the checkpointed prefix becomes visible after the controller confirms leadership. Fresh follower reports can then advance visibility further.

#### If the controller restarts

The controller keeps its metadata in memory. For a fixed-leader cluster, restart the brokers with their original IDs and data directories to register fresh sessions. Once the same brokers are online, recreate the topics with their original partition counts and replication factors. Resume consumers with `--from` if you saved their offsets.

Brokers send a heartbeat every second. The controller marks a broker offline after five seconds without a valid heartbeat and excludes it from new placements. Existing assignments remain in metadata. Inspect current broker status with `curl http://127.0.0.1:9090/brokers/status`.

#### Try leader election

Stop the previous cluster before reusing its ports. Repeat the startup steps in a fresh working directory and start the new controller with `--leader-election`. The flag applies to new topics.

```sh
./minikafka controller --listen 127.0.0.1:9090 --leader-election
```

Once the brokers are ready, create a replicated topic, commit a record, and find the leader.

```sh
./minikafka topic create failover-check --partitions 1 --replication-factor 3
./minikafka produce failover-check --value before-failover --acks=all
./minikafka describe
```

A leader renews a serving lease and asks the controller to approve increases to the high watermark. A leader whose lease expires stops accepting writes.

Stop the leader shown by `describe`. After the controller detects the outage and the lease hold period ends, it can promote an online assigned replica that proves it has the committed prefix. Promotion advances the leader epoch, discards uncommitted tails, and brings divergent followers back in line. The partition stays unavailable until a replica qualifies.

`describe` reports the stopped broker as unreachable and still prints the partition table. Once the `failover-check` row shows a new `BROKER` with a high watermark of 1, run `./minikafka consume failover-check` to read the record you committed before the outage.

This recovery path depends on the running controller retaining leases and approved watermarks in memory. Preserve the broker data directories if the controller loses that state.

When you're finished, stop the clients and servers with Ctrl-C. Keep the working directory if you want to inspect or reuse the broker logs.

## Browser playground

Run `./minikafka dashboard --playground` from the working directory and open `http://127.0.0.1:8080`. Select **Start traffic**, then **Cut link** on a follower to see pending records accumulate. Select **Heal link** to watch the follower catch up. The playground starts a dedicated local cluster with temporary storage. Stop the dashboard to end that cluster.

To inspect a manual cluster while it is running, use `./minikafka dashboard --controller 127.0.0.1:9090`.

### Request paths and source

The CLI and dashboard get metadata from the controller and then send record requests to brokers. The control and record paths use HTTP/JSON.

| Request | Destination and purpose |
| --- | --- |
| `POST /topics` and `GET /metadata` | The controller creates topics and returns partition placement. |
| `POST /brokers` and `POST /brokers/heartbeat` | Brokers register with the controller and report liveness. |
| `POST /partitions` | The controller sends a broker its partition assignment. |
| `POST /produce` and `GET /fetch` | The leader accepts appends and serves the committed prefix. |
| `GET /replica-fetch` | The leader sends records to a follower from its reported log end. |
| `GET /state` and `GET /local-fetch` | An inspector reads broker state or a local replica, including its pending records. |
| `POST /leadership` | A broker reports leadership progress to the controller when leader election is enabled. |

- Read the record storage and replication code. [Broker](internal/broker)
- Follow broker registration, partition placement, and election. [Controller](internal/controller)
- Trace producer routing and consumer offsets. [Client](internal/client)
- See how requests reach the core types. [HTTP transport](internal/transport)
- Read the assertions and process setup for the terminal demo. [Experiments](internal/experiment)


### Interactive web playground

```sh
go run ./cmd/minikafka dashboard --playground
```

Open `http://127.0.0.1:8080` and select **Start traffic**. The player starts a dedicated three-broker cluster with one replicated partition and leader election enabled. Choose **Cut link** on a follower to see records accumulate while waiting for commit. Select **Heal link** to watch the backlog drain while sends continue. You can also **Stop broker** and **Restart broker**, one fault at a time. Broker restarts use the playground's temporary disk storage.

Open **Replication** at `/replication` to inspect the same running cluster. Stop the leader and watch the timeline record the stop, the controller's heartbeat timeout, and the new leader and epoch. Restart the stopped broker and select **Inspect follower** on its card to see its log-end offset, lag, and membership in the leader's in-sync replica set. The controller panel shows its own view of broker liveness and partition placement. Both inspectors stay live while you select past timeline events.

Select a timeline event or move the slider to see the four stage counts at that moment. **Produced** counts send attempts, including rejected and unknown outcomes. **Logged** and **Committed** come from the leader. **Consumed** counts deliveries to the playground consumer. During a leader outage the chart leaves a gap and keeps the last observed counts labeled with their observation time.

The player retains about ten minutes of chart history. Stop the dashboard to end the playground and remove its temporary cluster data. For an existing cluster, run `dashboard --controller ADDR` to use the topic, producer, consumer, and record inspector.

## Build and test

```sh
go build ./...
go test ./...
go test -race ./...
go vet ./...
```
