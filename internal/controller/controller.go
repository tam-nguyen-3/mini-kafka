// Package controller models a single in-memory Kafka metadata authority.
// It does not implement KRaft consensus or controller failover.
package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

var (
	// ErrInvalidBrokerClient indicates a missing assignment client.
	ErrInvalidBrokerClient = errors.New("nil broker client")
	// ErrInvalidBrokerAddress indicates an empty or whitespace-only address.
	ErrInvalidBrokerAddress = errors.New("blank broker address")
	// ErrBrokerConflict indicates an ID already bound to another address.
	ErrBrokerConflict = errors.New("broker ID registered at another address")
	// ErrInvalidTopicName indicates an empty or whitespace-only topic name.
	ErrInvalidTopicName = errors.New("blank topic name")
	// ErrInvalidPartitionCount indicates a non-positive partition count.
	ErrInvalidPartitionCount = errors.New("partition count must be positive")
	// ErrInvalidReplicationFactor indicates a non-positive replication factor.
	ErrInvalidReplicationFactor = errors.New("replication factor must be positive")
	// ErrNoBrokers indicates that placement cannot start without a broker.
	ErrNoBrokers = errors.New("no brokers registered")
	// ErrInsufficientBrokers indicates that placement needs more online brokers.
	ErrInsufficientBrokers = errors.New("insufficient brokers for replication factor")
	// ErrTopicAlreadyExists indicates an already published topic.
	ErrTopicAlreadyExists = errors.New("topic already exists")
	// ErrPendingTopicConflict indicates a retry with different parameters.
	ErrPendingTopicConflict = errors.New("pending topic has a different partition count or replication factor")
)

// BrokerClient assigns storage for a topic partition. Repeated assignments are idempotent.
// Network implementations must also bound their waits with finite timeouts.
type BrokerClient interface {
	AssignPartition(ctx context.Context, target broker.BrokerInfo, placement broker.PartitionMetadata) error
}

type partitionAssignment struct {
	tp       broker.TopicPartition
	replicas []broker.BrokerInfo
}

type topicPlan struct {
	replicationFactor int
	partitions        []partitionAssignment
}

// Controller owns metadata, never broker-local logs. Construct it with New.
// Methods are safe for concurrent use; a Controller must not be copied.
// All state is lost on restart. Broker liveness affects new placements only.
type Controller struct {
	// LeaderElection enables leased leadership for new topics. Set before use.
	LeaderElection bool

	client     BrokerClient
	createGate chan struct{}
	mu         sync.RWMutex
	brokers    map[broker.BrokerID]brokerRegistration
	pending    map[string]topicPlan
	published  map[string][]broker.PartitionMetadata
	elections  map[broker.TopicPartition]*partitionLeadership
}

// New creates a controller, rejecting a nil BrokerClient.
func New(client BrokerClient) (*Controller, error) {
	if client == nil {
		return nil, ErrInvalidBrokerClient
	}
	return &Controller{
		client:     client,
		createGate: make(chan struct{}, 1),
		brokers:    make(map[broker.BrokerID]brokerRegistration),
		pending:    make(map[string]topicPlan),
		published:  make(map[string][]broker.PartitionMetadata),
		elections:  make(map[broker.TopicPartition]*partitionLeadership),
	}, nil
}

// RegisterBroker records a broker address for in-process callers.
func (c *Controller) RegisterBroker(id broker.BrokerID, addr string) error {
	_, err := c.RegisterBrokerSession(id, addr)
	return err
}

// CreateTopic assigns partition replicas to online brokers in round-robin
// order by broker ID. The first replica in each partition's assignment is its
// leader. The controller handles one topic creation at a time while continuing
// to accept broker registrations and serve metadata requests.
//
// The controller publishes topic metadata only after the brokers acknowledge
// every replica assignment. If creation fails after the controller chooses the
// replica placement, the topic stays pending and some brokers may already have
// local partition logs. Retrying with the same topic name, partition count,
// and replication factor resends all original assignments, including those
// the brokers already acknowledged.
func (c *Controller) CreateTopic(ctx context.Context, name string, numPartitions, replicationFactor int) error {
	if strings.TrimSpace(name) == "" {
		return ErrInvalidTopicName
	}
	if numPartitions < 1 {
		return ErrInvalidPartitionCount
	}
	if replicationFactor < 1 {
		return ErrInvalidReplicationFactor
	}
	select {
	case c.createGate <- struct{}{}:
		defer func() { <-c.createGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	plan, err := c.reservePlan(name, numPartitions, replicationFactor)
	if err != nil {
		return err
	}
	partitions := make([]broker.PartitionMetadata, len(plan.partitions))
	for i, a := range plan.partitions {
		ids := make([]broker.BrokerID, len(a.replicas))
		for j, target := range a.replicas {
			ids[j] = target.ID
		}
		partitions[i] = broker.PartitionMetadata{TopicPartition: a.tp, Leader: ids[0], Replicas: ids}
		if c.LeaderElection {
			partitions[i].Epoch = 1
		}
		for _, target := range a.replicas {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("assign %s to broker %d: %w", a.tp, target.ID, err)
			}
			if err := c.client.AssignPartition(ctx, target, partitions[i]); err != nil {
				return fmt.Errorf("assign %s to broker %d: %w", a.tp, target.ID, err)
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("publish topic %q: %w", name, err)
	}
	c.published[name] = partitions
	for i, p := range partitions {
		if p.Epoch != 0 {
			c.elections[p.TopicPartition] = &partitionLeadership{index: i, proofs: make(map[broker.BrokerID]replicaProof)}
		}
	}
	delete(c.pending, name)
	return nil
}

// reservePlan returns an immutable plan; the creation gate protects its use.
func (c *Controller) reservePlan(name string, count, replicationFactor int) (topicPlan, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.published[name]; ok {
		return topicPlan{}, fmt.Errorf("%w: %q", ErrTopicAlreadyExists, name)
	}
	if plan, ok := c.pending[name]; ok {
		if len(plan.partitions) != count || plan.replicationFactor != replicationFactor {
			return topicPlan{}, fmt.Errorf("%w: %q", ErrPendingTopicConflict, name)
		}
		return plan, nil
	}
	if len(c.brokers) == 0 {
		return topicPlan{}, ErrNoBrokers
	}
	now := time.Now()
	brokers := slices.DeleteFunc(c.sortedBrokers(), func(b broker.BrokerInfo) bool {
		return !c.brokers[b.ID].online(now)
	})
	if replicationFactor > len(brokers) {
		return topicPlan{}, fmt.Errorf("%w: requested %d, online %d", ErrInsufficientBrokers, replicationFactor, len(brokers))
	}
	plan := topicPlan{replicationFactor: replicationFactor, partitions: make([]partitionAssignment, count)}
	for i := range plan.partitions {
		replicas := make([]broker.BrokerInfo, replicationFactor)
		for j := range replicas {
			replicas[j] = brokers[(i%len(brokers)+j)%len(brokers)]
		}
		plan.partitions[i] = partitionAssignment{tp: broker.TopicPartition{Topic: name, Partition: i}, replicas: replicas}
	}
	c.pending[name] = plan
	return plan, nil
}

// sortedBrokers requires the state lock and returns fresh storage.
func (c *Controller) sortedBrokers() []broker.BrokerInfo {
	brokers := make([]broker.BrokerInfo, 0, len(c.brokers))
	for _, b := range c.brokers {
		brokers = append(brokers, b.info)
	}
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].ID < brokers[j].ID })
	return brokers
}

// Metadata returns copied, non-nil lists sorted by broker ID and by topic /
// partition number. Pending partitions are hidden, even if stored on brokers.
func (c *Controller) Metadata() broker.ClusterMetadata {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.metadataLocked(time.Now())
}

// Observe reads placement and heartbeat status at the same controller instant.
func (c *Controller) Observe() (broker.ClusterMetadata, []BrokerStatus) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	now := time.Now()
	return c.metadataLocked(now), c.brokerStatusesLocked(now)
}

func (c *Controller) metadataLocked(now time.Time) broker.ClusterMetadata {
	metadata := broker.ClusterMetadata{Brokers: c.sortedBrokers(), Partitions: make([]broker.PartitionMetadata, 0)}
	for _, partitions := range c.published {
		for _, p := range partitions {
			if p.Epoch != 0 {
				p.Unavailable = c.elections[p.TopicPartition].leaderUnavailable(p.Leader, c.brokers[p.Leader], now)
			}
			p.Replicas = slices.Clone(p.Replicas)
			metadata.Partitions = append(metadata.Partitions, p)
		}
	}
	sort.Slice(metadata.Partitions, func(i, j int) bool {
		a, b := metadata.Partitions[i], metadata.Partitions[j]
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		return a.Partition < b.Partition
	})
	return metadata
}
