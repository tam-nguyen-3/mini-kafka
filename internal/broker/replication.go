package broker

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"
)

const replicaBatchSize = 128
const replicaPollInterval = 100 * time.Millisecond

type MetadataReader interface {
	Metadata(context.Context) (ClusterMetadata, error)
}

type ReplicaFetcher interface {
	ReplicaFetch(context.Context, BrokerInfo, BrokerID, TopicPartition, int64, int) (FetchResult, error)
}

// RunReplication maintains leader ISR and discovers follower assignments.
// Placements and registered addresses are immutable in the current controller.
// Known workers therefore keep pulling during a controller outage.
func (b *Broker) RunReplication(ctx context.Context, controller MetadataReader, fetcher ReplicaFetcher, logger *slog.Logger) {
	started := make(map[TopicPartition]bool)
	var workers sync.WaitGroup
	defer workers.Wait()
	workers.Go(func() { b.runISRExpiry(ctx) })
	for ctx.Err() == nil {
		snapshot, err := controller.Metadata(ctx)
		if err == nil {
			leaders := make(map[BrokerID]BrokerInfo, len(snapshot.Brokers))
			for _, info := range snapshot.Brokers {
				leaders[info.ID] = info
			}
			for _, m := range snapshot.Partitions {
				tp := m.TopicPartition
				if started[tp] || m.Leader == b.ID || !slices.Contains(m.Replicas, b.ID) {
					continue
				}
				leader, ok := leaders[m.Leader]
				log := b.followerLog(tp, m.Leader)
				if !ok || log == nil {
					continue
				}
				started[tp] = true
				workers.Go(func() { b.pullReplica(ctx, tp, log, leader, fetcher, logger) })
			}
		} else if ctx.Err() == nil {
			logger.Warn("replication metadata request failed", "error", err)
		}
		if !waitForPoll(ctx, time.Second) {
			return
		}
	}
}

// A published placement alone cannot authorize a recovered or unassigned log.
func (b *Broker) followerLog(tp TopicPartition, leader BrokerID) *Log {
	b.mu.RLock()
	defer b.mu.RUnlock()
	p := b.partitions[tp]
	if b.closed || p == nil || p.metadata == nil || p.metadata.Leader != leader || leader == b.ID {
		return nil
	}
	return p.Log
}

func (b *Broker) pullReplica(ctx context.Context, tp TopicPartition, log *Log, leader BrokerInfo, fetcher ReplicaFetcher, logger *slog.Logger) {
	for ctx.Err() == nil {
		offset := log.NextOffset()
		batch, err := fetcher.ReplicaFetch(ctx, leader, b.ID, tp, offset, replicaBatchSize)
		if err == nil {
			err = batch.Validate(offset, replicaBatchSize)
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Warn("replica fetch failed", "partition", tp, "leader", leader.ID, "offset", offset, "error", err)
		} else {
			for _, record := range batch.Records {
				if err := b.AppendReplica(tp, leader.ID, record); err != nil {
					// Storage failures require reopening the log. Assignment or
					// offset conflicts require intervention; never skip the record.
					logger.Error("replication stopped", "partition", tp, "leader", leader.ID, "offset", record.Offset, "error", err)
					return
				}
			}
			if offset+int64(len(batch.Records)) < batch.LogEndOffset {
				continue
			}
		}
		if !waitForPoll(ctx, replicaPollInterval) {
			return
		}
	}
}

func waitForPoll(ctx context.Context, interval time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(interval):
		return true
	}
}
