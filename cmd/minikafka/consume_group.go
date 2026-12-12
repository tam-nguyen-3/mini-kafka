package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/protocol"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

func consumeGroup(ctx context.Context, topic string, o options, mc *transport.HTTPControllerClient, bc *transport.HTTPBrokerClient, out, diag *output) error {
	fetcher := &snapshotFetcher{base: bc, owners: make(map[broker.TopicPartition]broker.BrokerID)}
	consumer, err := client.NewConsumer(mc, fetcher)
	if err != nil {
		return err
	}
	syncReq := protocol.GroupSyncRequest{Group: o.group, Topic: topic, Member: rand.Text()}
	// Bound the whole poll and idle wait so slow partitions or a long poll interval
	// cannot use the entire session. Sync renews even when the member has no work.
	pollTimeout := controller.GroupSessionTimeout / 3
	idleWait := min(o.interval, pollTimeout)
	var generation string
	lastErrors := make(map[broker.TopicPartition]string)
	for {
		state, err := mc.SyncGroup(ctx, syncReq)
		if err != nil {
			return fmt.Errorf("sync group %q: %w", o.group, err)
		}
		if state.Generation != generation {
			tps := make([]broker.TopicPartition, len(state.Partitions))
			for i, p := range state.Partitions {
				tps[i] = broker.TopicPartition{Topic: topic, Partition: p.Partition}
			}
			if err = consumer.Assign(ctx, tps...); err != nil {
				return err
			}
			for i, tp := range tps {
				if err = consumer.Seek(ctx, tp, state.Partitions[i].NextOffset); err != nil {
					return err
				}
			}
			if generation == "" {
				out.header()
				if out.err != nil {
					return out.err
				}
			}
			generation = state.Generation
			clear(lastErrors)
		}

		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		result, pollErr := consumer.Poll(pollCtx, 1)
		cancel()
		if err := ctx.Err(); err != nil {
			return err
		}
		if pollErr != nil && !errors.Is(pollErr, context.DeadlineExceeded) {
			return pollErr
		}
		for _, failure := range result.PartitionErrors {
			if message := failure.Error(); lastErrors[failure.TopicPartition] != message {
				diag.printf("%s\n", message)
				lastErrors[failure.TopicPartition] = message
			}
		}
		if diag.err != nil {
			return diag.err
		}
		if len(result.Records) == 0 {
			if err := waitForPoll(ctx, idleWait); err != nil {
				return err
			}
			continue
		}

		r := result.Records[0]
		delete(lastErrors, r.TopicPartition)
		out.storedRecord(r.TopicPartition, fetcher.owners[r.TopicPartition], r.Record)
		if out.err != nil {
			return out.err
		}
		next := r.Offset + 1
		err = mc.CommitGroup(ctx, protocol.GroupCommitRequest{
			Group: syncReq.Group, Member: syncReq.Member, Generation: generation,
			GroupPartition: controller.GroupPartition{Partition: r.Partition, NextOffset: next},
		})
		if err != nil && !errors.Is(err, controller.ErrStaleGroupGeneration) {
			return unconfirmedGroupCommit{fmt.Errorf("group %q could not confirm commit for %s at next offset %d: %w", o.group, r.TopicPartition, next, err)}
		}
		// A stale commit leaves the next Sync to pick up the new generation and seek.
	}
}
