package broker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrNotEnoughReplicas is a refusal to append because the ISR is too small.
var ErrNotEnoughReplicas = errors.New("not enough in-sync replicas")

// ErrProduceUnconfirmed means a record may have been appended without replication confirmation.
var ErrProduceUnconfirmed = errors.New("produce acknowledgment unconfirmed")

// ProduceAll waits for the appended record to be committed with enough ISR members.
func (b *Broker) ProduceAll(ctx context.Context, tp TopicPartition, key, value string) (int64, error) {
	p, offset, epoch, err := b.appendRecord(ctx, tp, key, value, true)
	if err != nil {
		return 0, err
	}
	if err := b.waitForCommit(ctx, p, offset, epoch); err != nil {
		return 0, fmt.Errorf("%w for %s offset %d: %w", ErrProduceUnconfirmed, tp, offset, err)
	}
	return offset, nil
}

func (b *Broker) waitForCommit(ctx context.Context, p *Partition, offset int64, epoch uint64) error {
	for {
		b.mu.RLock()
		if b.closed {
			b.mu.RUnlock()
			return ErrClosed
		}
		p.progressMu.Lock()
		if p.metadata.Epoch != epoch || p.metadata.Leader != b.ID || !p.canServe(time.Now()) {
			p.progressMu.Unlock()
			b.mu.RUnlock()
			return ErrNotLeader
		}
		until := p.leaseUntil
		committed := p.highWatermark > offset && p.hasMinISR()
		if !committed && p.progressChanged == nil {
			p.progressChanged = make(chan struct{})
		}
		changed := p.progressChanged
		p.progressMu.Unlock()
		b.mu.RUnlock()

		if committed {
			return nil
		}
		var expiry <-chan time.Time
		var timer *time.Timer
		if epoch != 0 {
			timer = time.NewTimer(time.Until(until))
			expiry = timer.C
		}
		select {
		case <-ctx.Done():
		case <-changed:
		case <-expiry:
		}
		if timer != nil {
			timer.Stop()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// notifyProgress wakes all current waiters. The caller holds the progress lock
// or has exclusive broker access.
func (p *Partition) notifyProgress() {
	if p.progressChanged != nil {
		close(p.progressChanged)
		p.progressChanged = nil
	}
}
