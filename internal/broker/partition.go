package broker

import "sync"

type Partition struct {
	progressMu    sync.RWMutex // lock order: broker, progress, log
	highWatermark int64
	followerEnds  map[BrokerID]int64
	ID            int
	Log           *Log
	metadata      *PartitionMetadata // protected by the owning broker's mutex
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
func (p *Partition) installPlacement(m *PartitionMetadata, local BrokerID) {
	p.metadata = m
	if m.Leader != local {
		p.highWatermark = 0
		return
	}
	p.followerEnds = make(map[BrokerID]int64, len(m.Replicas)-1)
	for _, id := range m.Replicas[1:] {
		p.followerEnds[id] = 0
	}
	p.advanceWatermark(p.Log.NextOffset())
}

// A restored checkpoint is an already committed prefix. Fresh reports from
// every assigned follower are required before extending it.
func (p *Partition) advanceWatermark(leaderEnd int64) {
	end := leaderEnd
	for _, followerEnd := range p.followerEnds {
		end = min(end, followerEnd)
	}
	p.highWatermark = max(p.highWatermark, end)
}
