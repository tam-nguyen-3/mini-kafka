package broker

import (
	"context"
	"time"
)

// DefaultReplicaLagTimeout is the time a follower can go without fetching or catching up.
const DefaultReplicaLagTimeout = 30 * time.Second

// DefaultMinInSyncReplicas permits a partition leader to commit on its own.
const DefaultMinInSyncReplicas = 1

// hasMinISR counts the leader and requires the partition progress lock or exclusive broker access.
func (p *Partition) hasMinISR() bool {
	count := 1
	for _, follower := range p.followers {
		if count >= p.minInSyncReplicas {
			return true
		}
		if follower.inSync {
			count++
		}
	}
	return count >= p.minInSyncReplicas
}

type followerProgress struct {
	session              string
	end                  int64
	leaderEndAtLastFetch int64
	lastFetch            time.Time
	lastCaughtUp         time.Time
	inSync               bool
}

func (f *followerProgress) recordFetch(offset, leaderEnd int64, now time.Time) {
	switch {
	case offset == leaderEnd:
		f.lastCaughtUp = now
	case offset >= f.leaderEndAtLastFetch:
		// The follower reached the log end observed on its previous fetch.
		f.lastCaughtUp = f.lastFetch
	}
	f.end = offset
	f.leaderEndAtLastFetch = leaderEnd
	f.lastFetch = now
}

func (b *Broker) replicaLagTimeout() time.Duration {
	if b.ReplicaLagTimeout > 0 {
		return b.ReplicaLagTimeout
	}
	return DefaultReplicaLagTimeout
}

func (b *Broker) runISRExpiry(ctx context.Context) {
	timeout := b.replicaLagTimeout()
	ticker := time.NewTicker(min(time.Second, timeout-timeout/2))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.expireFollowers(time.Now(), timeout)
		}
	}
}

func (b *Broker) expireFollowers(now time.Time, timeout time.Duration) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return
	}
	for _, p := range b.partitions {
		if p.metadata == nil || p.metadata.Leader != b.ID || len(p.metadata.Replicas) == 1 {
			continue
		}
		p.progressMu.Lock()
		changed := false
		for _, f := range p.followers {
			if f.inSync && (now.Sub(f.lastFetch) >= timeout || now.Sub(f.lastCaughtUp) >= timeout) {
				f.inSync = false
				changed = true
			}
		}
		if changed {
			p.advanceWatermark(p.Log.NextOffset())
		}
		p.progressMu.Unlock()
	}
}
