package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"
)

// ErrUnknownTopicOrPartition indicates that this broker does not host a partition.
var ErrUnknownTopicOrPartition = errors.New("unknown topic or partition")

// ErrNotLeader is a definite refusal to append to a local copy.
var ErrNotLeader = errors.New("broker is not the partition leader")

// ErrReplicaAssignment indicates a replication request inconsistent with local placement.
var ErrReplicaAssignment = errors.New("replication request does not match follower assignment")

// ErrAssignmentConflict indicates a different placement for an assigned local log.
var ErrAssignmentConflict = errors.New("partition already has a different assignment")

// ErrInvalidPlacement indicates a replica set that cannot be installed on this broker.
var ErrInvalidPlacement = errors.New("invalid partition placement")

// ErrInvalidClock indicates a missing record timestamp source.
var ErrInvalidClock = errors.New("record clock must not be nil")

// Broker holds local partition storage. Its zero value is ready for assignment.
// A Broker must not be copied after first use.
type Broker struct {
	ID BrokerID
	// ReplicaLagTimeout must be set before use. Zero selects the default.
	ReplicaLagTimeout time.Duration
	// MinInSyncReplicas must be set before use. Zero selects the default.
	MinInSyncReplicas int

	mu              sync.RWMutex
	partitions      map[TopicPartition]*Partition
	now             func() time.Time
	dataDir         string // broker-specific directory; empty selects memory mode
	closed          bool
	closeErr        error
	leadership      LeadershipClient
	session         string
	checkpointMu    sync.Mutex // serializes checkpoint snapshots and replacements
	savedWatermarks map[TopicPartition]int64
}

// NewWithClock supplies observational record timestamps for clock experiments.
// now must be safe for concurrent calls across partitions and must not call back
// into this broker. It never controls offsets, routing, or network deadlines.
// A nil clock returns ErrInvalidClock; the zero-value Broker uses time.Now.
func NewWithClock(id BrokerID, now func() time.Time) (*Broker, error) {
	if now == nil {
		return nil, ErrInvalidClock
	}
	return &Broker{ID: id, now: now}, nil
}

// AssignPartition installs controller placement after opening local storage.
func (b *Broker) AssignPartition(m PartitionMetadata) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if err := m.validateFor(b.ID); err != nil {
		return err
	}
	p, err := b.openPartition(m.TopicPartition)
	if err != nil {
		return err
	}
	if p.metadata != nil {
		if p.metadata.Leader != m.Leader || p.metadata.Epoch != m.Epoch || !slices.Equal(p.metadata.Replicas, m.Replicas) {
			return fmt.Errorf("%w: %s", ErrAssignmentConflict, m.TopicPartition)
		}
		return nil
	}
	m.Replicas = slices.Clone(m.Replicas)
	p.installPlacement(&m, b.ID, b.MinInSyncReplicas)
	return nil
}

// RestoreMetadata applies published placements to recovered, unassigned logs.
// A live assignment received during startup takes precedence.
func (b *Broker) RestoreMetadata(snapshot ClusterMetadata) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	updates := make(map[*Partition]*PartitionMetadata)
	for _, m := range snapshot.Partitions {
		p := b.partitions[m.TopicPartition]
		if !slices.Contains(m.Replicas, b.ID) || p != nil && p.metadata != nil {
			continue
		}
		if p == nil && m.Epoch == 0 {
			continue
		}
		if err := m.validateFor(b.ID); err != nil {
			return err
		}
		if p == nil {
			var err error
			p, err = b.openPartition(m.TopicPartition)
			if err != nil {
				return err
			}
		}
		m.Replicas = slices.Clone(m.Replicas)
		if _, exists := updates[p]; exists {
			return fmt.Errorf("%w: duplicate placement for %s", ErrInvalidPlacement, m.TopicPartition)
		}
		updates[p] = &m
	}
	for p, metadata := range updates {
		p.installPlacement(metadata, b.ID, b.MinInSyncReplicas)
	}
	return nil
}

// openPartition requires exclusive access to the broker.
func (b *Broker) openPartition(tp TopicPartition) (*Partition, error) {
	if p := b.partitions[tp]; p != nil {
		return p, nil
	}
	var p *Partition
	if b.dataDir == "" {
		p = NewPartition(tp.Partition)
	} else {
		path, err := b.partitionPath(tp)
		if err != nil {
			return nil, err
		}
		p, err = OpenPartition(tp.Partition, path)
		if err != nil {
			return nil, err
		}
	}
	p.Log.now = b.now
	if b.partitions == nil {
		b.partitions = make(map[TopicPartition]*Partition)
	}
	b.partitions[tp] = p
	return p, nil
}

// Close rejects new writes and assignments and closes every partition. Reads
// retain their cached records. Lock order is always broker before partition log.
// Repeated calls return the original aggregate result. Errors from logs closed
// directly before this call must be handled by the caller that closed them.
func (b *Broker) Close() error {
	b.checkpointMu.Lock()
	defer b.checkpointMu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		var checkpointErr error
		if b.dataDir != "" {
			checkpointErr = b.writeCheckpoint(b.watermarksLocked())
		}

		b.closeErr = b.closePartitions(checkpointErr)
	}
	return b.closeErr
}

// closePartitions requires exclusive access to the broker.
func (b *Broker) closePartitions(prior error) error {
	failures := []error{prior}
	for tp, p := range b.partitions {
		p.notifyProgress()
		if err := p.Close(); err != nil {
			failures = append(failures, fmt.Errorf("close %s: %w", tp, err))
		}
	}
	return errors.Join(failures...)
}

// Produce appends to a partition led by this broker and returns its assigned offset.
// It returns an error wrapping ErrUnknownTopicOrPartition if tp is not hosted.
// Storage and lifecycle failures propagate from the partition's log.
func (b *Broker) Produce(tp TopicPartition, key, value string) (int64, error) {
	return b.ProduceContext(context.Background(), tp, key, value)
}

func (b *Broker) ProduceContext(ctx context.Context, tp TopicPartition, key, value string) (int64, error) {
	_, offset, _, err := b.appendRecord(ctx, tp, key, value, false)
	return offset, err
}

func (b *Broker) appendRecord(ctx context.Context, tp TopicPartition, key, value string, requireMinISR bool) (*Partition, int64, uint64, error) {
	b.prepareLeadership(ctx, tp)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, 0, 0, ErrClosed
	}
	p, err := b.leaderPartition(tp)
	if err != nil {
		return nil, 0, 0, err
	}
	p.progressMu.Lock()
	defer p.progressMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	if !p.canServe(time.Now()) {
		return nil, 0, 0, ErrNotLeader
	}
	if requireMinISR && !p.hasMinISR() {
		return nil, 0, 0, fmt.Errorf("produce %s: %w (minimum %d)", tp, ErrNotEnoughReplicas, p.minInSyncReplicas)
	}
	record, err := p.Append(key, value)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("produce %s: %w", tp, err)
	}
	if !p.canServe(time.Now()) {
		return nil, 0, 0, fmt.Errorf("produce %s: %w (leader lease expired during append)", tp, ErrProduceUnconfirmed)
	}
	p.advanceWatermark(record.Offset + 1)
	return p, record.Offset, p.metadata.Epoch, nil
}

// AppendReplica applies a record fetched from source to a local follower log.
func (b *Broker) AppendReplica(tp TopicPartition, source BrokerID, record Record) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	p, exists := b.partitions[tp]
	if !exists {
		return fmt.Errorf("%w: %s", ErrUnknownTopicOrPartition, tp)
	}
	if p.metadata == nil || p.metadata.Epoch != 0 || p.metadata.Leader == b.ID || p.metadata.Leader != source {
		return fmt.Errorf("%w: %s from broker %d on broker %d", ErrReplicaAssignment, tp, source, b.ID)
	}
	if err := p.AppendReplica(record); err != nil {
		return fmt.Errorf("append replica %s: %w", tp, err)
	}
	return nil
}

// Fetch returns a copy of up to maxRecords records starting at offset.
// It returns an error wrapping ErrUnknownTopicOrPartition if tp is not hosted;
// otherwise it propagates ReadFrom's offset and limit errors.
func (b *Broker) Fetch(tp TopicPartition, offset int64, maxRecords int) ([]Record, error) {
	result, err := b.FetchWithLEO(tp, offset, maxRecords)
	return result.Records, err
}

// FetchResult is one partition's copied records and log-end offset at fetch time.
// LEO is the next append offset, not a cross-partition clock or committed offset.
type FetchResult struct {
	Records       []Record `json:"records"`
	LogEndOffset  int64    `json:"logEndOffset"`
	HighWatermark *int64   `json:"highWatermark,omitempty"` // consumer fetches only
}

// ErrInvalidFetchResponse indicates records or LEO inconsistent with the requested batch.
var ErrInvalidFetchResponse = errors.New("invalid fetch response")

// Validate checks the complete batch before a caller consumes any of its records.
func (r FetchResult) Validate(offset int64, max int) error {
	if offset < 0 || max < 1 || len(r.Records) > max || r.LogEndOffset < offset || int64(len(r.Records)) > r.LogEndOffset-offset {
		return ErrInvalidFetchResponse
	}
	if len(r.Records) == 0 && offset < r.LogEndOffset {
		return ErrInvalidFetchResponse
	}
	for i, v := range r.Records {
		if v.Offset != offset+int64(i) {
			return ErrInvalidFetchResponse
		}
	}
	return nil
}

// FetchWithLEO returns an atomic log snapshot with the same errors as Fetch.
func (b *Broker) FetchWithLEO(tp TopicPartition, offset int64, maxRecords int) (FetchResult, error) {
	b.mu.RLock()
	p, exists := b.partitions[tp]
	b.mu.RUnlock()
	if !exists {
		return FetchResult{}, fmt.Errorf("%w: %s", ErrUnknownTopicOrPartition, tp)
	}

	records, leo, err := p.Log.ReadFromWithLEO(offset, maxRecords)
	return FetchResult{Records: records, LogEndOffset: leo}, err
}

// PartitionState describes a hosted partition's log and replication progress.
type PartitionState struct {
	TopicPartition
	LogEndOffset  int64      `json:"logEndOffset"`
	HighWatermark *int64     `json:"highWatermark,omitempty"` // present on the leader
	ISR           []BrokerID `json:"isr,omitempty"`           // present on the leader
	Epoch         uint64     `json:"leaderEpoch,omitempty"`
	Serving       bool       `json:"serving,omitempty"` // managed leader has a valid lease
}

// State returns a fresh slice of hosted partitions, sorted by topic and then
// partition number. An empty broker returns an empty slice.
// Each log-end offset is read safely, but concurrent appends mean the result
// is not an atomic snapshot of all logs at one instant.
func (b *Broker) State() []PartitionState {
	b.mu.RLock()
	state := make([]PartitionState, 0, len(b.partitions))
	for tp, p := range b.partitions {
		p.progressMu.RLock()
		local := PartitionState{TopicPartition: tp, LogEndOffset: p.Log.NextOffset()}
		if p.metadata != nil {
			local.Epoch = p.metadata.Epoch
		}
		if p.metadata != nil && p.metadata.Leader == b.ID {
			local.Serving = local.Epoch != 0 && p.canServe(time.Now())
			local.HighWatermark = new(p.highWatermark)
			local.ISR = append(local.ISR, b.ID)
			for _, id := range p.metadata.Replicas[1:] {
				if p.followers[id].inSync {
					local.ISR = append(local.ISR, id)
				}
			}
		}
		p.progressMu.RUnlock()
		state = append(state, local)
	}
	b.mu.RUnlock()

	sort.Slice(state, func(i, j int) bool {
		if state[i].Topic != state[j].Topic {
			return state[i].Topic < state[j].Topic
		}
		return state[i].Partition < state[j].Partition
	})
	return state
}
