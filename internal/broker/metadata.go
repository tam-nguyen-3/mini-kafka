package broker

// BrokerID identifies a broker independently of its network address.
type BrokerID int

// BrokerInfo describes how to identify and reach a broker.
type BrokerInfo struct {
	ID   BrokerID `json:"id"`
	Addr string   `json:"addr"`
}

// PartitionMetadata identifies the brokers assigned to a partition. Replicas
// lists the leader first, followed by the other brokers in placement order.
type PartitionMetadata struct {
	TopicPartition
	Leader   BrokerID   `json:"leader"`
	Replicas []BrokerID `json:"replicas"`
}

// ClusterMetadata describes brokers and partition placement without holding
// record storage. Topics are represented by names in the partition list.
type ClusterMetadata struct {
	Brokers    []BrokerInfo        `json:"brokers"`
	Partitions []PartitionMetadata `json:"partitions"`
}
