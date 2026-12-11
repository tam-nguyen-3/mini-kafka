package broker

import (
	"fmt"
	"time"
)

// ValidateCommitted checks both the physical range and the visible batch.
func (r FetchResult) ValidateCommitted(offset int64, limit int) error {
	if r.HighWatermark == nil || *r.HighWatermark < 0 || *r.HighWatermark > r.LogEndOffset || offset > r.LogEndOffset {
		return ErrInvalidFetchResponse
	}
	// A valid physical position at or above HW must return an empty batch.
	r.LogEndOffset = max(*r.HighWatermark, offset)
	return r.Validate(offset, limit)
}

// leaderPartition requires the broker lock.
func (b *Broker) leaderPartition(tp TopicPartition) (*Partition, error) {
	p := b.partitions[tp]
	if p == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknownTopicOrPartition, tp)
	}
	if p.metadata == nil || p.metadata.Leader != b.ID || !p.canServe(time.Now()) {
		return nil, fmt.Errorf("%w: %s on broker %d", ErrNotLeader, tp, b.ID)
	}
	return p, nil
}

// ConsumerFetch returns only the committed portion of a leader log.
func (b *Broker) ConsumerFetch(tp TopicPartition, offset int64, limit int) (FetchResult, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	p, err := b.leaderPartition(tp)
	if err != nil {
		return FetchResult{}, err
	}
	p.progressMu.RLock()
	defer p.progressMu.RUnlock()
	records, leo, err := p.Log.readThrough(offset, limit, p.highWatermark)
	return FetchResult{Records: records, LogEndOffset: leo, HighWatermark: new(p.highWatermark)}, err
}

// ReplicaFetch records only the requesting follower's reported next offset.
// The returned records still need to be appended by that follower.
func (b *Broker) ReplicaFetch(tp TopicPartition, follower BrokerID, offset int64, limit int) (FetchResult, error) {
	return b.ReplicaFetchAtEpoch(tp, follower, ReplicaReport{}, offset, limit)
}

func (b *Broker) ReplicaFetchAtEpoch(tp TopicPartition, follower BrokerID, report ReplicaReport, offset int64, limit int) (FetchResult, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return FetchResult{}, ErrClosed
	}
	p, err := b.leaderPartition(tp)
	if err != nil {
		return FetchResult{}, err
	}
	p.progressMu.Lock()
	defer p.progressMu.Unlock()
	if p.metadata.Epoch != report.Epoch || !p.canServe(time.Now()) {
		return FetchResult{}, ErrNotLeader
	}
	progress, ok := p.followers[follower]
	if !ok {
		return FetchResult{}, fmt.Errorf("%w: broker %d for %s", ErrReplicaAssignment, follower, tp)
	}
	records, leo, err := p.Log.ReadFromWithLEO(offset, limit)
	if err != nil {
		return FetchResult{}, err
	}
	now := time.Now()
	if report.Epoch != 0 {
		prefix, ok := p.Log.prefix(offset)
		if !ok || prefix.Digest != report.Digest || report.Session == "" {
			return FetchResult{}, ErrReplicaConflict
		}
		if progress.session != report.Session {
			*progress = followerProgress{session: report.Session, leaderEndAtLastFetch: leo, inSync: progress.inSync}
		}
	}
	progress.recordFetch(offset, leo, now)
	if !progress.inSync && offset >= p.highWatermark && now.Sub(progress.lastCaughtUp) < b.replicaLagTimeout() {
		progress.inSync = true
		p.notifyProgress()
	}
	p.advanceWatermark(leo)
	return FetchResult{Records: records, LogEndOffset: leo}, nil
}
