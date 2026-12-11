package broker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func newReplicatedProduceBroker(t *testing.T) (*Broker, TopicPartition) {
	t.Helper()
	b := &Broker{ID: 1, MinInSyncReplicas: 2, ReplicaLagTimeout: time.Second}
	tp := TopicPartition{Topic: "acks"}
	if err := b.AssignPartition(PartitionMetadata{TopicPartition: tp, Leader: 1, Replicas: []BrokerID{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Produce(tp, "", "committed"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []BrokerID{2, 3} {
		if _, err := b.ReplicaFetch(tp, id, 1, 10); err != nil {
			t.Fatal(err)
		}
	}
	return b, tp
}

func TestProduceAllRejectsBelowMinISR(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, tp := newReplicatedProduceBroker(t)
		time.Sleep(b.ReplicaLagTimeout)
		b.expireFollowers(time.Now(), b.ReplicaLagTimeout)
		if _, err := b.ProduceAll(t.Context(), tp, "", "rejected"); !errors.Is(err, ErrNotEnoughReplicas) {
			t.Fatalf("produce all below min ISR: %v", err)
		}
		if offset, err := b.Produce(tp, "", "pending"); err != nil || offset != 1 {
			t.Fatalf("leader append after rejection: offset=%d err=%v", offset, err)
		}
		visible, err := b.ConsumerFetch(tp, 0, 10)
		if err != nil || visible.LogEndOffset != 2 || *visible.HighWatermark != 1 ||
			len(visible.Records) != 1 || visible.Records[0].Value != "committed" {
			t.Fatalf("consumer fetch below min ISR: %+v err=%v", visible, err)
		}
	})
}

func TestProduceAllWaitsWhenISRDropsBelowMinimum(t *testing.T) {
	for _, outcome := range []string{"recovery", "deadline"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b, tp := newReplicatedProduceBroker(t)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				type result struct {
					offset int64
					err    error
				}
				done := make(chan result, 1)
				go func() {
					offset, err := b.ProduceAll(ctx, tp, "", "waiting")
					done <- result{offset, err}
				}()
				assertPending := func(isr ...BrokerID) {
					t.Helper()
					synctest.Wait()
					select {
					case result := <-done:
						t.Fatalf("produce completed early: %+v", result)
					default:
					}
					state := b.State()[0]
					if state.LogEndOffset != 2 || *state.HighWatermark != 1 || !slices.Equal(state.ISR, isr) {
						t.Fatalf("pending produce: LEO=%d HW=%d ISR=%v", state.LogEndOffset, *state.HighWatermark, state.ISR)
					}
				}
				assertPending(1, 2, 3)
				// Two replicas have the record, but the third is still in ISR.
				if _, err := b.ReplicaFetch(tp, 2, 2, 10); err != nil {
					t.Fatal(err)
				}
				assertPending(1, 2, 3)
				time.Sleep(b.ReplicaLagTimeout)
				b.expireFollowers(time.Now(), b.ReplicaLagTimeout)
				assertPending(1)

				if outcome == "recovery" {
					if _, err := b.ReplicaFetch(tp, 2, 2, 10); err != nil {
						t.Fatal(err)
					}
					if got := <-done; got.err != nil || got.offset != 1 {
						t.Fatalf("produce after rejoin: %+v", got)
					}
					return
				}
				got := <-done
				if !errors.Is(got.err, ErrProduceUnconfirmed) || !errors.Is(got.err, context.DeadlineExceeded) {
					t.Fatalf("produce after deadline: %+v", got)
				}
				state := b.State()[0]
				if state.LogEndOffset != 2 || *state.HighWatermark != 1 {
					t.Fatalf("pending record after deadline: LEO=%d HW=%d", state.LogEndOffset, *state.HighWatermark)
				}
			})
		})
	}
}

func TestProduceAllCapsMinimumAtReplicationFactor(t *testing.T) {
	b := &Broker{ID: 1, MinInSyncReplicas: 2}
	tp := TopicPartition{Topic: "single"}
	if err := b.AssignPartition(singleReplica(tp, b.ID)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if offset, err := b.ProduceAll(ctx, tp, "", "value"); err != nil || offset != 0 {
		t.Fatalf("single replica ack: offset=%d err=%v", offset, err)
	}
}
