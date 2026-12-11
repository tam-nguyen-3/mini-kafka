package broker

import (
	"context"
	"time"
)

// The broker measures its lease from request start. The controller holds
// authority longer, allowing for clock-rate differences without using wall time.
const (
	LeaderLeaseDuration = 2 * time.Second
	LeaderLeaseHold     = 3 * time.Second
)

// CommitPoint identifies a prefix, with Offset the first uncommitted offset.
type CommitPoint struct {
	Offset int64  `json:"offset"`
	Digest string `json:"digest"`
}

type LeadershipRequest struct {
	TopicPartition
	BrokerID BrokerID            `json:"brokerId"`
	Session  string              `json:"session"`
	Epoch    uint64              `json:"epoch"`
	Proof    *CommitPoint        `json:"proof,omitempty"`
	Proposal *CommitPoint        `json:"proposal,omitempty"`
	Replicas map[BrokerID]string `json:"replicas,omitempty"`
}

type LeadershipState struct {
	Placement PartitionMetadata `json:"placement"`
	Committed CommitPoint       `json:"committed"`
	Leader    BrokerInfo        `json:"leader"`
	Lease     bool              `json:"lease"`
}

type LeadershipClient interface {
	SyncLeadership(context.Context, LeadershipRequest) (LeadershipState, error)
}

type EpochReplicaFetcher interface {
	ReplicaFetchAtEpoch(context.Context, BrokerInfo, BrokerID, TopicPartition, ReplicaReport, int64, int) (FetchResult, error)
}

// ReplicaReport identifies which replica session has appended a matching prefix.
type ReplicaReport struct {
	Epoch   uint64
	Session string
	Digest  string
}
