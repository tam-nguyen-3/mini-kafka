// Package protocol defines the HTTP JSON wire format. It models a small subset
// of Kafka operations; it is not compatible with Kafka's binary protocol.
package protocol

import (
	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
)

// RegisterBrokerRequest advertises a broker ID and destination.
type RegisterBrokerRequest = broker.BrokerInfo

// RegisterBrokerResponse identifies the current heartbeat session.
type RegisterBrokerResponse struct {
	Session string `json:"session"`
}

type BrokerHeartbeatRequest struct {
	ID      broker.BrokerID `json:"id"`
	Session string          `json:"session"`
}

type BrokerStatusResponse struct {
	Brokers []controller.BrokerStatus `json:"brokers"`
}

type GroupSyncRequest = controller.GroupSyncRequest
type GroupSyncResponse = controller.GroupSyncResponse
type GroupCommitRequest = controller.GroupCommitRequest

// AssignPartitionRequest identifies storage to create idempotently.
type AssignPartitionRequest = broker.PartitionMetadata

// DefaultReplicationFactor applies when a topic request omits the factor.
const DefaultReplicationFactor = 1

// CreateTopicRequest requests a fixed number of partitions and copies per partition.
type CreateTopicRequest struct {
	Name              string `json:"name"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replicationFactor"`
}

const (
	AcksLeader = "1"
	AcksAll    = "all"
)

// ProduceRequest appends a string key/value to one partition. Omitted acks selects the leader.
type ProduceRequest struct {
	broker.TopicPartition
	Key   string `json:"key"`
	Value string `json:"value"`
	Acks  string `json:"acks,omitempty"`
}

// ProduceResponse reports the assigned offset and confirms all-acks when requested.
type ProduceResponse struct {
	Offset int64  `json:"offset"`
	Acks   string `json:"acks,omitempty"`
}

// FetchRequest is encoded as query parameters by the HTTP transport.
type FetchRequest struct {
	broker.TopicPartition
	Offset     int64
	MaxRecords int
}

// FetchResponse contains records and LEO from the same log snapshot.
type FetchResponse = broker.FetchResult

// MetadataResponse describes destinations and published ownership.
type MetadataResponse = broker.ClusterMetadata

// StateResponse describes only the responding broker’s local storage.
type StateResponse struct {
	Partitions []broker.PartitionState `json:"partitions"`
}

// EmptyResponse acknowledges a successful operation.
type EmptyResponse struct{}

// ErrorCode is a stable machine-readable failure identifier.
type ErrorCode string

const (
	CodeReplicaAssignment        ErrorCode = "invalid_replica"
	CodeNotLeader                ErrorCode = "not_leader"
	CodeAssignmentConflict       ErrorCode = "assignment_conflict"
	CodeInvalidPlacement         ErrorCode = "invalid_placement"
	CodeInvalidRequest           ErrorCode = "invalid_request"
	CodeInvalidBrokerAddress     ErrorCode = "invalid_broker_address"
	CodeInvalidTopicName         ErrorCode = "invalid_topic_name"
	CodeInvalidPartitionCount    ErrorCode = "invalid_partition_count"
	CodeInvalidReplicationFactor ErrorCode = "invalid_replication_factor"
	CodeInvalidMaxRecords        ErrorCode = "invalid_max_records"
	CodeOffsetOutOfRange         ErrorCode = "offset_out_of_range"
	CodeUnknownTopicOrPartition  ErrorCode = "unknown_topic_or_partition"
	CodeBrokerConflict           ErrorCode = "broker_conflict"
	CodeStaleBrokerSession       ErrorCode = "stale_broker_session"
	CodeInvalidGroupRequest      ErrorCode = "invalid_group_request"
	CodeGroupTopicConflict       ErrorCode = "group_topic_conflict"
	CodeStaleGroupGeneration     ErrorCode = "stale_group_generation"
	CodeGroupPartitionNotOwned   ErrorCode = "group_partition_not_owned"
	CodeGroupOffsetRegression    ErrorCode = "group_offset_regression"
	CodeTopicAlreadyExists       ErrorCode = "topic_already_exists"
	CodePendingTopicConflict     ErrorCode = "pending_topic_conflict"
	CodeNoBrokers                ErrorCode = "no_brokers"
	CodeInsufficientBrokers      ErrorCode = "insufficient_brokers"
	CodeUnavailable              ErrorCode = "unavailable"
	CodeDeadlineExceeded         ErrorCode = "deadline_exceeded"
	CodeCanceled                 ErrorCode = "canceled"
	CodeInternal                 ErrorCode = "internal_error"
	CodeStorageError             ErrorCode = "storage_error"
	CodeNotEnoughReplicas        ErrorCode = "not_enough_replicas"
	CodeProduceUnconfirmed       ErrorCode = "produce_unconfirmed"
	CodeNotFound                 ErrorCode = "not_found"
	CodeMethodNotAllowed         ErrorCode = "method_not_allowed"
	CodeBodyTooLarge             ErrorCode = "body_too_large"
	CodeUnsupportedMediaType     ErrorCode = "unsupported_media_type"
)

// ErrorResponse retains a stable code and human-readable diagnostics.
type ErrorResponse struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}
