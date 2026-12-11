package broker

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// ConfigureLeadership connects the broker to its registered controller session.
func (b *Broker) ConfigureLeadership(client LeadershipClient, session string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.leadership, b.session = client, session
}

func (p *Partition) canServe(now time.Time) bool {
	return p.metadata.Epoch == 0 || (p.epochReady && now.Before(p.leaseUntil))
}

// SyncPartition exchanges epoch-scoped proof, a proposed commit, and write authority.
func (b *Broker) SyncPartition(ctx context.Context, tp TopicPartition) (LeadershipState, error) {
	b.mu.RLock()
	p := b.partitions[tp]
	client, session := b.leadership, b.session
	b.mu.RUnlock()
	if p == nil || client == nil {
		return LeadershipState{}, ErrUnknownTopicOrPartition
	}
	p.electionMu.Lock()
	defer p.electionMu.Unlock()

	b.mu.RLock()
	if b.closed || p.metadata == nil || p.metadata.Epoch == 0 {
		b.mu.RUnlock()
		return LeadershipState{}, ErrNotLeader
	}
	p.progressMu.RLock()
	req := LeadershipRequest{TopicPartition: tp, BrokerID: b.ID, Session: session, Epoch: p.metadata.Epoch}
	if proof, ok := p.Log.prefix(p.approved.Offset); ok {
		req.Proof = &proof
	}
	if p.metadata.Leader == b.ID && p.canServe(time.Now()) {
		if end := p.watermarkCandidate(p.Log.NextOffset()); end > p.approved.Offset {
			if prefix, ok := p.Log.prefix(end); ok {
				req.Proposal = &prefix
				req.Replicas = make(map[BrokerID]string)
				for id, follower := range p.followers {
					if follower.inSync {
						req.Replicas[id] = follower.session
					}
				}
			}
		}
	}
	p.progressMu.RUnlock()
	b.mu.RUnlock()

	// A delayed reply consumes the lease rather than extending authority.
	leaseUntil := time.Now().Add(LeaderLeaseDuration)
	state, err := client.SyncLeadership(ctx, req)
	if err != nil {
		return LeadershipState{}, err
	}
	if err := b.applyLeadership(p, state, leaseUntil); err != nil {
		return LeadershipState{}, err
	}
	return state, nil
}

func (b *Broker) applyLeadership(p *Partition, state LeadershipState, leaseUntil time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	m := state.Placement
	if m.TopicPartition != p.metadata.TopicPartition || m.Epoch < p.metadata.Epoch ||
		state.Committed.Offset < max(p.approved.Offset, p.highWatermark) {
		return ErrNotLeader
	}
	if err := m.validateFor(b.ID); err != nil {
		return err
	}
	if m.Epoch == p.metadata.Epoch && m.Leader != p.metadata.Leader {
		return ErrNotLeader
	}
	if m.Epoch > p.metadata.Epoch {
		p.epochReady = false
		p.leaseUntil = time.Time{}
		p.notifyProgress()
	}
	previous := p.approved
	p.approved = state.Committed
	if !p.epochReady {
		p.metadata = &m
		through, ok := p.Log.prefix(state.Committed.Offset)
		cut := state.Committed.Offset
		if !ok || through != state.Committed {
			if m.Leader == b.ID || m.Unavailable {
				return nil // Keep possible election evidence until a leader is available.
			}
			cut = 0
			if prefix, ok := p.Log.prefix(previous.Offset); ok && prefix == previous {
				cut = previous.Offset
			}
		}
		if err := p.Log.truncate(cut); err != nil {
			return err
		}
		p.installPlacement(&m, b.ID, b.MinInSyncReplicas)
		if m.Epoch > 1 && m.Leader == b.ID {
			for _, follower := range p.followers {
				follower.inSync = false
			}
		}
		p.epochReady = true
	}
	p.metadata = &m
	if m.Leader == b.ID && state.Lease && time.Now().Before(leaseUntil) {
		if point, ok := p.Log.prefix(state.Committed.Offset); !ok || point != state.Committed {
			p.leaseUntil = time.Time{}
			return ErrReplicaConflict
		}
		p.leaseUntil = leaseUntil
		p.applyWatermark(state.Committed.Offset)
	} else {
		p.leaseUntil = time.Time{}
	}
	return nil
}

// RunLeadership renews authority and syncs managed replicas even when idle.
func (b *Broker) RunLeadership(ctx context.Context, fetcher EpochReplicaFetcher, logger *slog.Logger) {
	for ctx.Err() == nil {
		for _, tp := range b.managedPartitions() {
			state, err := b.SyncPartition(ctx, tp)
			if err == nil && state.Placement.Leader != b.ID && !state.Placement.Unavailable {
				err = b.replicateEpoch(ctx, tp, state, fetcher)
			}
			if err != nil && ctx.Err() == nil {
				logger.Debug("partition leadership sync failed", "partition", tp, "error", err)
			}
		}
		if !waitForPoll(ctx, replicaPollInterval) {
			return
		}
	}
}

func (b *Broker) managedPartitions() []TopicPartition {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var partitions []TopicPartition
	for tp, p := range b.partitions {
		if p.metadata != nil && p.metadata.Epoch != 0 {
			partitions = append(partitions, tp)
		}
	}
	return partitions
}

func (b *Broker) replicateEpoch(ctx context.Context, tp TopicPartition, state LeadershipState, fetcher EpochReplicaFetcher) error {
	b.mu.RLock()
	p := b.partitions[tp]
	if b.closed || !p.epochReady || p.metadata.Epoch != state.Placement.Epoch {
		b.mu.RUnlock()
		return ErrReplicaAssignment
	}
	offset := p.Log.NextOffset()
	point, _ := p.Log.prefix(offset)
	report := ReplicaReport{Epoch: state.Placement.Epoch, Session: b.session, Digest: point.Digest}
	b.mu.RUnlock()

	batch, err := fetcher.ReplicaFetchAtEpoch(ctx, state.Leader, b.ID, tp, report, offset, replicaBatchSize)
	if err != nil {
		return err
	}
	if err := batch.Validate(offset, replicaBatchSize); err != nil {
		return err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || p.metadata.Epoch != state.Placement.Epoch || p.metadata.Leader != state.Leader.ID {
		return ErrReplicaAssignment
	}
	for _, record := range batch.Records {
		if err := p.AppendReplica(record); err != nil {
			return fmt.Errorf("replicate %s in epoch %d: %w", tp, state.Placement.Epoch, err)
		}
	}
	return nil
}

func (b *Broker) prepareLeadership(ctx context.Context, tp TopicPartition) {
	b.mu.RLock()
	p := b.partitions[tp]
	refresh := p != nil && p.metadata != nil && p.metadata.Leader == b.ID &&
		p.metadata.Epoch != 0 && !p.canServe(time.Now())
	b.mu.RUnlock()
	if refresh && ctx.Err() == nil {
		_, _ = b.SyncPartition(ctx, tp)
	}
}
