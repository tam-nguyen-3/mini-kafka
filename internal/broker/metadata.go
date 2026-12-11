package broker

import (
	"errors"
	"fmt"
)

// ErrBrokerUnreachable signals a transport failure with an uncertain write outcome.
var ErrBrokerUnreachable = errors.New("broker connection failed")

// BrokerID identifies a broker independently of its network address.
type BrokerID int

// BrokerInfo describes how to identify and reach a broker.
type BrokerInfo struct {
	ID   BrokerID `json:"id"`
	Addr string   `json:"addr"`
}

// PartitionMetadata identifies the brokers assigned to a partition. Replicas
// lists the leader first, followed by the other brokers in placement order.
// A nonzero Epoch identifies a partition managed by leader election.
type PartitionMetadata struct {
	TopicPartition
	Leader      BrokerID   `json:"leader"`
	Replicas    []BrokerID `json:"replicas"`
	Epoch       uint64     `json:"leaderEpoch,omitempty"`
	Unavailable bool       `json:"unavailable,omitempty"`
}

func (m PartitionMetadata) validateFor(id BrokerID) error {
	if len(m.Replicas) == 0 || m.Replicas[0] != m.Leader {
		return fmt.Errorf("%w: %s must list its leader first", ErrInvalidPlacement, m.TopicPartition)
	}
	seen := make(map[BrokerID]bool, len(m.Replicas))
	for _, replica := range m.Replicas {
		if seen[replica] {
			return fmt.Errorf("%w: duplicate broker %d for %s", ErrInvalidPlacement, replica, m.TopicPartition)
		}
		seen[replica] = true
	}
	if !seen[id] {
		return fmt.Errorf("%w: broker %d is outside the replica set for %s", ErrInvalidPlacement, id, m.TopicPartition)
	}
	return nil
}

// ClusterMetadata describes brokers and partition placement without holding
// record storage. Topics are represented by names in the partition list.
type ClusterMetadata struct {
	Brokers    []BrokerInfo        `json:"brokers"`
	Partitions []PartitionMetadata `json:"partitions"`
}
