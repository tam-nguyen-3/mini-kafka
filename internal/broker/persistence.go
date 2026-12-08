package broker

import (
	"encoding/base32"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const topicDirectoryPrefix = "v1."

var topicDirectoryEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

func topicDirectoryName(topic string) string {
	return topicDirectoryPrefix + topicDirectoryEncoding.EncodeToString([]byte(topic))
}

// NewPersistentWithClock recovers every local partition before returning. Saved
// local partitions do not establish controller ownership. One process must own
// this broker directory, and ID must remain unchanged throughout its lifetime.
func NewPersistentWithClock(id BrokerID, dataDir string, now func() time.Time) (_ *Broker, err error) {
	b, err := NewWithClock(id, now)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(dataDir) == "" {
		return nil, fmt.Errorf("%w: data directory must not be blank", ErrStorage)
	}
	root, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("%w: data directory: %w", ErrStorage, err)
	}
	b.dataDir = filepath.Join(root, fmt.Sprintf("broker-%d", id))
	defer func() {
		if err != nil {
			// Failed recovery must never rewrite the checkpoint.
			err = b.closePartitions(err)
		}
	}()
	if err := b.recoverPartitions(); err != nil {
		return nil, fmt.Errorf("%w: recover broker %d: %w", ErrStorage, id, err)
	}
	return b, nil
}

func (b *Broker) partitionPath(tp TopicPartition) (string, error) {
	if strings.TrimSpace(tp.Topic) == "" || tp.Partition < 0 {
		return "", fmt.Errorf("%w: invalid topic-partition %q/%d", ErrStorage, tp.Topic, tp.Partition)
	}
	topic := topicDirectoryName(tp.Topic)
	return filepath.Join(b.dataDir, topic, strconv.Itoa(tp.Partition)+".log"), nil
}

func (b *Broker) recoverPartitions() error {
	if err := mkdirDurable(b.dataDir); err != nil {
		return err
	}
	topics, err := os.ReadDir(b.dataDir)
	if err != nil {
		return err
	}
	for _, entry := range topics {
		if entry.Type().IsRegular() && (entry.Name() == checkpointName || entry.Name() == checkpointTemp) {
			continue
		}
		encoded, hasPrefix := strings.CutPrefix(entry.Name(), topicDirectoryPrefix)
		topic, err := topicDirectoryEncoding.DecodeString(encoded)
		if !hasPrefix || err != nil || !entry.IsDir() || strings.TrimSpace(string(topic)) == "" ||
			topicDirectoryName(string(topic)) != entry.Name() {
			return fmt.Errorf("invalid topic directory %q", entry.Name())
		}
		partitions, err := os.ReadDir(filepath.Join(b.dataDir, entry.Name()))
		if err != nil {
			return err
		}
		for _, file := range partitions {
			name := strings.TrimSuffix(file.Name(), ".log")
			id, err := strconv.Atoi(name)
			if err != nil || id < 0 || strconv.Itoa(id)+".log" != file.Name() || !file.Type().IsRegular() {
				return fmt.Errorf("invalid partition file %q", filepath.Join(entry.Name(), file.Name()))
			}
			if _, err := b.openPartition(TopicPartition{Topic: string(topic), Partition: id}); err != nil {
				return err
			}
		}
	}
	return b.recoverCheckpoint()
}
