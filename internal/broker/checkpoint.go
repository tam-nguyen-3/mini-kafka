package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const checkpointName = "hw.checkpoint"
const checkpointTemp = checkpointName + ".tmp"

type checkpointEntry struct {
	Topic         string `json:"topic"`
	Partition     *int   `json:"partition"`
	HighWatermark *int64 `json:"highWatermark"`
}

type checkpoint struct {
	Version    int               `json:"version"`
	Partitions []checkpointEntry `json:"partitions"`
}

func (b *Broker) recoverCheckpoint() error {
	data, err := os.ReadFile(filepath.Join(b.dataDir, checkpointName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return fmt.Errorf("%s: %w", checkpointName, err)
	}
	if c.Version != 1 || c.Partitions == nil {
		return fmt.Errorf("invalid %s version or partition list", checkpointName)
	}
	saved := make(map[TopicPartition]int64)
	for _, e := range c.Partitions {
		if strings.TrimSpace(e.Topic) == "" || e.Partition == nil || e.HighWatermark == nil {
			return fmt.Errorf("invalid %s entry: missing topic, partition or high watermark", checkpointName)
		}
		tp := TopicPartition{Topic: e.Topic, Partition: *e.Partition}
		p := b.partitions[tp]
		hw := *e.HighWatermark
		if _, duplicate := saved[tp]; duplicate || p == nil || hw < 0 || hw > p.Log.NextOffset() {
			return fmt.Errorf("invalid %s entry for %s (HW %d)", checkpointName, tp, hw)
		}
		saved[tp] = hw
	}
	for tp, hw := range saved {
		// ConsumerFetch requires confirmed local leadership before exposing it.
		b.partitions[tp].highWatermark = hw
	}
	b.savedWatermarks = saved
	return nil
}

func (b *Broker) RunCheckpoints(ctx context.Context, logger *slog.Logger) {
	if b.dataDir == "" {
		return
	}
	ticks := time.NewTicker(5 * time.Second)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
			if err := b.checkpointWatermarks(); err != nil {
				logger.Error("high watermark checkpoint failed", "error", err)
			}
		}
	}
}

func (b *Broker) checkpointWatermarks() error {
	b.checkpointMu.Lock()
	defer b.checkpointMu.Unlock()
	b.mu.RLock()
	ends := b.watermarksLocked()
	b.mu.RUnlock()
	return b.writeCheckpoint(ends)
}

// Caller holds the broker lock. Preserve recovered entries awaiting assignment.
func (b *Broker) watermarksLocked() map[TopicPartition]int64 {
	ends := make(map[TopicPartition]int64)
	for tp, p := range b.partitions {
		p.progressMu.RLock()
		if p.highWatermark > 0 {
			ends[tp] = p.highWatermark
		}
		p.progressMu.RUnlock()
	}
	return ends
}

// Caller serializes writers with checkpointMu. Publish the snapshot only after
// both the file and its replacement directory entry have been synced.
func (b *Broker) writeCheckpoint(ends map[TopicPartition]int64) error {
	if maps.Equal(ends, b.savedWatermarks) {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(ends), func(a, b TopicPartition) int {
		if c := strings.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return cmp.Compare(a.Partition, b.Partition)
	})
	c := checkpoint{Version: 1, Partitions: make([]checkpointEntry, 0, len(keys))}
	for _, tp := range keys {
		c.Partitions = append(c.Partitions, checkpointEntry{tp.Topic, new(tp.Partition), new(ends[tp])})
	}
	tmp := filepath.Join(b.dataDir, checkpointTemp)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(c)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(b.dataDir, checkpointName)); err != nil {
		return err
	}
	if err := syncDirectory(b.dataDir); err != nil {
		return err
	}
	b.savedWatermarks = ends
	return nil
}
