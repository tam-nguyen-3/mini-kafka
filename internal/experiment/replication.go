package experiment

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
	"github.com/tam-nguyen-3/mini-kafka/internal/protocol"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

func (r *runner) replication(ctx context.Context) error {
	for _, minimum := range []int{3, 2} {
		cfg := r.cfg
		cfg.OutputDir = filepath.Join(r.cfg.OutputDir, fmt.Sprintf("min-isr-%d", minimum))
		cfg.Writer = r.out
		if err := runReplicationPass(ctx, cfg, minimum); err != nil {
			return fmt.Errorf("minimum ISR %d: %w", minimum, err)
		}
	}
	r.printf("\nResults after the stopped follower left ISR and before it restarted:\n")
	r.printf("%-12s %-22s %-24s %s\n", "MINIMUM ISR", "PENDING ACKS=ALL", "FRESH ACKS=ALL", "CONSUMER-VISIBLE OFFSETS")
	r.printf("%-12d %-22s %-24s %s\n", 3, "waited for restart", "not_enough_replicas", "0")
	r.printf("%-12d %-22s %-24s %s\n", 2, "succeeded", "succeeded", "0–3")
	return nil
}

func runReplicationPass(ctx context.Context, cfg Config, minimum int) (err error) {
	r, err := newRunner(cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.close(), r.outputErr) }()
	r.printf("\nReplication factor 3, minimum ISR %d\n", minimum)
	brokerFlags := []string{
		"--data-dir", filepath.Join(r.cfg.OutputDir, "data"),
		"--min-in-sync-replicas", fmt.Sprint(minimum),
		"--replica-lag-time-max", "3s",
	}
	if err := r.startCluster(ctx, brokerFlags...); err != nil {
		return err
	}
	tp := broker.TopicPartition{Topic: "replication-demo"}
	if err := r.mc.CreateTopic(ctx, tp.Topic, 1, 3); err != nil {
		return fmt.Errorf("create %s: %w", tp, err)
	}
	metadata, err := r.mc.Metadata(ctx)
	if err != nil {
		return err
	}
	if len(metadata.Partitions) != 1 || metadata.Partitions[0].TopicPartition != tp || len(metadata.Partitions[0].Replicas) != 3 {
		return fmt.Errorf("unexpected placement for %s: %+v", tp, metadata.Partitions)
	}
	placement := metadata.Partitions[0]
	leader := r.targets[placement.Leader-1]
	stoppedIndex := int(placement.Replicas[1] - 1)
	healthy := r.targets[placement.Replicas[2]-1]
	fullISR := placement.Replicas
	degradedISR := []broker.BrokerID{leader.ID, healthy.ID}
	state := func(label string, logEnd, watermark int64, isr []broker.BrokerID) error {
		want := broker.PartitionState{TopicPartition: tp, LogEndOffset: logEnd, HighWatermark: &watermark, ISR: isr}
		if err := r.awaitReplicationState(ctx, leader, want); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		r.printf("%s: leader=%d ISR=%v LEO=%d HW=%d\n", label, leader.ID, isr, logEnd, watermark)
		return nil
	}

	// Send writes directly to the leader so the wait can outlast the legacy
	// fault proxy's two-second timeout without changing the replication path.
	writeTarget := leader
	writeTarget.Addr = r.backendAddrs[leader.ID-1]
	writer, err := transport.NewHTTPBrokerClient(18 * time.Second)
	if err != nil {
		return err
	}
	values := []string{"baseline", "leader-ack", "waiting-replication-ack", "follow-up"}
	produce := func(ctx context.Context, offset int, acks string) error {
		got, err := writer.ProduceWithAcks(ctx, writeTarget, tp, "demo", values[offset], acks)
		if err != nil {
			return fmt.Errorf("produce %q with acks=%s: %w", values[offset], acks, err)
		}
		if got != int64(offset) {
			return fmt.Errorf("produce %q: got offset %d, want %d", values[offset], got, offset)
		}
		return nil
	}
	consumer, err := client.NewConsumer(r.mc, r.bc)
	if err != nil {
		return err
	}
	if err := consumer.Assign(ctx, tp); err != nil {
		return err
	}
	nextOffset := 0
	poll := func(end int) error {
		result, err := consumer.Poll(ctx, len(values)+1)
		if err != nil || len(result.PartitionErrors) != 0 || len(result.Records) != end-nextOffset {
			return fmt.Errorf("consumer from offset %d: got %+v, error %v, want %d records", nextOffset, result, err, end-nextOffset)
		}
		offsets := make([]int64, 0, len(result.Records))
		for i, record := range result.Records {
			offset := nextOffset + i
			if record.TopicPartition != tp || !matchesReplicationRecord(record.Record, offset, values[offset]) {
				return fmt.Errorf("consumer offset %d: unexpected record %+v", offset, record)
			}
			offsets = append(offsets, record.Offset)
		}
		r.printf("Consumer poll from %d: offsets %v\n", nextOffset, offsets)
		nextOffset = end
		return nil
	}

	if err := produce(ctx, 0, protocol.AcksAll); err != nil {
		return err
	}
	if err := state("Baseline committed with acks=all at offset 0", 1, 1, fullISR); err != nil {
		return err
	}
	stopped := r.targets[stoppedIndex]
	r.printf("Stopping follower %d with SIGKILL\n", stopped.ID)
	if err := r.brokers[stoppedIndex].stop(syscall.SIGKILL); err != nil {
		return err
	}
	if err := produce(ctx, 1, protocol.AcksLeader); err != nil {
		return err
	}
	r.printf("acks=1 succeeded at offset 1\n")

	ackCtx, cancelAck := context.WithCancel(ctx)
	ackDone := make(chan struct{})
	var ackErr error
	go func() {
		defer close(ackDone)
		ackErr = produce(ackCtx, 2, protocol.AcksAll)
	}()
	defer func() { cancelAck(); <-ackDone }()
	assertWaiting := func() error {
		select {
		case <-ackDone:
			return fmt.Errorf("acks=all at offset 2 returned before commitment: %v", ackErr)
		default:
			return nil
		}
	}
	if err := state("Both writes appended before follower eviction", 3, 1, fullISR); err != nil {
		return err
	}
	if err := r.verifyReplicationLog(ctx, leader, tp, values[:3]); err != nil {
		return err
	}
	if err := poll(1); err != nil {
		return err
	}
	if err := assertWaiting(); err != nil {
		return err
	}
	r.printf("acks=all at offset 2 is still waiting\n")

	watermark := int64(3)
	if minimum == 3 {
		watermark = 1
	}
	if err := state("Follower left ISR", 3, watermark, degradedISR); err != nil {
		return err
	}
	if err := r.awaitReplicationState(ctx, healthy, broker.PartitionState{TopicPartition: tp, LogEndOffset: 3}); err != nil {
		return err
	}
	restartFollower := func() error {
		r.printf("Restarting follower %d with its original data directory\n", stopped.ID)
		_, err := r.startBroker(ctx, stoppedIndex, true, brokerFlags...)
		return err
	}
	if minimum == 3 {
		err := produce(ctx, 3, protocol.AcksAll)
		if !errors.Is(err, broker.ErrNotEnoughReplicas) {
			return fmt.Errorf("fresh acks=all while below minimum ISR: got %v, want not_enough_replicas", err)
		}
		r.printf("Fresh request rejected: %v\n", err)
		if err := state("Rejected write did not append", 3, 1, degradedISR); err != nil {
			return err
		}
		if err := poll(1); err != nil {
			return err
		}
		if err := assertWaiting(); err != nil {
			return err
		}
		if err := restartFollower(); err != nil {
			return err
		}
	}
	select {
	case <-ackDone:
		if ackErr != nil {
			return ackErr
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	r.printf("Waiting acks=all succeeded at offset 2\n")
	if err := poll(3); err != nil {
		return err
	}
	if err := produce(ctx, 3, protocol.AcksAll); err != nil {
		return err
	}
	r.printf("Fresh acks=all succeeded at offset 3\n")
	if err := poll(4); err != nil {
		return err
	}
	if minimum == 2 {
		if err := state("New write committed while follower was offline", 4, 4, degradedISR); err != nil {
			return err
		}
		if err := restartFollower(); err != nil {
			return err
		}
	}
	if err := state("Follower rejoined and all records committed", 4, 4, fullISR); err != nil {
		return err
	}
	for _, replica := range r.targets {
		if err := r.verifyReplicationLog(ctx, replica, tp, values); err != nil {
			return err
		}
	}
	r.printf("ASSERT: the consumer and all three replicas agree on offsets 0–3 and their values\n")
	return r.check()
}

func (r *runner) awaitReplicationState(ctx context.Context, target broker.BrokerInfo, want broker.PartitionState) error {
	var states []broker.PartitionState
	var stateErr error
	err := r.await(ctx, fmt.Sprintf("broker %d replication state", target.ID), func() bool {
		states, stateErr = r.bc.State(ctx, target)
		return stateErr == nil && slices.ContainsFunc(states, func(got broker.PartitionState) bool {
			return got.TopicPartition == want.TopicPartition && got.LogEndOffset == want.LogEndOffset &&
				(want.HighWatermark == nil || (got.HighWatermark != nil && *got.HighWatermark == *want.HighWatermark && slices.Equal(got.ISR, want.ISR)))
		})
	})
	if err != nil {
		return fmt.Errorf("%w (LEO wanted %d, ISR wanted %v, last state %+v, last state error %v)", err, want.LogEndOffset, want.ISR, states, stateErr)
	}
	return nil
}

func (r *runner) verifyReplicationLog(ctx context.Context, target broker.BrokerInfo, tp broker.TopicPartition, values []string) error {
	result, err := r.bc.LocalFetch(ctx, target, tp, 0, len(values)+1)
	if err != nil {
		return fmt.Errorf("read broker %d log: %w", target.ID, err)
	}
	if result.LogEndOffset != int64(len(values)) || len(result.Records) != len(values) {
		return fmt.Errorf("broker %d: got LEO %d and %d records, want %d", target.ID, result.LogEndOffset, len(result.Records), len(values))
	}
	for offset, value := range values {
		if record := result.Records[offset]; !matchesReplicationRecord(record, offset, value) {
			return fmt.Errorf("broker %d offset %d: unexpected record %+v", target.ID, offset, record)
		}
	}
	return nil
}

func matchesReplicationRecord(record broker.Record, offset int, value string) bool {
	return record.Offset == int64(offset) && record.Key == "demo" && record.Value == value
}
