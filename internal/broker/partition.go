package broker

import (
	"sync"
	"time"
)

type Partition struct {
	progressMu        sync.RWMutex // lock order: broker, progress, log
	highWatermark     int64
	progressChanged   chan struct{}
	minInSyncReplicas int
	followers         map[BrokerID]*followerProgress
	electionMu        sync.Mutex // serializes this partition's control RPCs; never acquired under b.mu
	approved          CommitPoint
	leaseUntil        time.Time
	epochReady        bool
	ID                int
	Log               *Log
	metadata          *PartitionMetadata // protected by the owning broker's mutex
}

func NewPartition(id int) *Partition {
	return &Partition{
		ID:  id,
		Log: NewLog(),
	}
}

// OpenPartition opens or recovers the partition's persistent log.
func OpenPartition(id int, path string) (*Partition, error) {
	log, err := OpenLog(path)
	if err != nil {
		return nil, err
	}
	return &Partition{ID: id, Log: log}, nil
}

func (p *Partition) Append(key, value string) (Record, error) {
	return p.Log.Append(key, value)
}

// AppendReplica stores a record using the leader's offset and timestamp.
func (p *Partition) AppendReplica(record Record) error {
	return p.Log.AppendReplica(record)
}

// Close releases the log. Only the first call can return a close error.
func (p *Partition) Close() error { return p.Log.Close() }

func (p *Partition) ReadFrom(offset int64, maxRecords int) ([]Record, error) {
	return p.Log.ReadFrom(offset, maxRecords)
}

// Called under the broker write lock, before requests can use the placement.
func (p *Partition) installPlacement(m *PartitionMetadata, local BrokerID, minISR int) {
	p.metadata = m
	if m.Leader != local {
		p.highWatermark = 0
		return
	}
	p.minInSyncReplicas = min(max(DefaultMinInSyncReplicas, minISR), len(m.Replicas))
	leaderEnd := p.Log.NextOffset()
	// Give assigned followers one timeout window to send fresh progress.
	now := time.Now()
	p.followers = make(map[BrokerID]*followerProgress, len(m.Replicas)-1)
	for _, id := range m.Replicas[1:] {
		p.followers[id] = &followerProgress{
			leaderEndAtLastFetch: leaderEnd,
			lastFetch:            now,
			lastCaughtUp:         now,
			inSync:               true,
		}
	}
	p.advanceWatermark(leaderEnd)
}

// A restored checkpoint is an already committed prefix. Only replicas in ISR
// participate in advancing it, and the ISR must meet the minimum size.
func (p *Partition) advanceWatermark(leaderEnd int64) {
	if p.metadata != nil && p.metadata.Epoch != 0 {
		return // The controller must approve the advance first.
	}
	p.applyWatermark(p.watermarkCandidate(leaderEnd))
}

func (p *Partition) watermarkCandidate(leaderEnd int64) int64 {
	if !p.hasMinISR() {
		return p.highWatermark
	}
	end := leaderEnd
	for _, follower := range p.followers {
		if follower.inSync {
			end = min(end, follower.end)
		}
	}
	return end
}

func (p *Partition) applyWatermark(end int64) {
	if end > p.highWatermark {
		p.highWatermark = end
		p.notifyProgress()
	}
}
