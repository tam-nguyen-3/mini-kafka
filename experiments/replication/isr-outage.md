# Replication acknowledgments during a follower outage

Run from the repository root:

```sh
./scripts/demo.sh --scenario replication
```

## Setup

Each pass started a fresh controller and three disk-backed brokers with one partition and replication factor 3. We committed offset `0` with `acks=all`, then stopped follower 2 with `SIGKILL`. The leader, controller, and other follower stayed up. The replica lag timeout was three seconds in both passes.

While follower 2 was still in the in-sync replica set (ISR), `acks=1` returned at offset `1` and an `acks=all` request appended offset `2` and waited. The leader’s log end reached `3`, but its high watermark stayed at `1`. The consumer could read only offset `0`.

## Results

| Minimum ISR | Pending `acks=all` at offset `2` | Fresh `acks=all` request | Consumer-visible offsets before restart |
| --- | --- | --- | --- |
| 3 | Waited until follower 2 restarted and caught up. | Returned `not_enough_replicas` before append. The log end stayed at `3`. | `0` |
| 2 | Succeeded after follower 2 left ISR and the other follower caught up. | Succeeded at offset `3` while follower 2 was still offline. | `0–3` |

After follower 2 restarted with its original data directory, both passes finished with all three replicas in sync. The consumer and each replica matched on offsets `0–3` and their values.
