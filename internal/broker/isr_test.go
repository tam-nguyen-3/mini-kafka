package broker

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestISRTimeoutAndRejoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &Broker{ID: 1, ReplicaLagTimeout: 2 * time.Second}
		tp := TopicPartition{Topic: "isr"}
		if err := b.AssignPartition(PartitionMetadata{TopicPartition: tp, Leader: 1, Replicas: []BrokerID{1, 2, 3, 4}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go b.runISRExpiry(ctx)
		synctest.Wait()

		produce := func() {
			t.Helper()
			if _, err := b.Produce(tp, "", "value"); err != nil {
				t.Fatal(err)
			}
		}
		fetch := func(id BrokerID, offset int64) FetchResult {
			t.Helper()
			result, err := b.ReplicaFetch(tp, id, offset, 10)
			if err != nil {
				t.Fatal(err)
			}
			return result
		}
		assertState := func(hw int64, isr ...BrokerID) {
			t.Helper()
			state := b.State()[0]
			if *state.HighWatermark != hw || !slices.Equal(state.ISR, isr) {
				t.Fatalf("HW=%d ISR=%v, want HW=%d ISR=%v", *state.HighWatermark, state.ISR, hw, isr)
			}
		}

		produce()
		for _, id := range []BrokerID{2, 3, 4} {
			fetch(id, 1)
		}
		for offset := int64(1); offset <= 3; offset++ {
			time.Sleep(500 * time.Millisecond)
			produce()
			fetch(2, 1)      // Fetches regularly without catching up.
			fetch(3, offset) // Reaches the log end observed on its previous fetch.
		}
		assertState(1, 1, 2, 3, 4)
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		assertState(3, 1, 3) // Both the slow follower and the silent one expired.

		batch := fetch(2, 1)
		if len(batch.Records) != 3 || batch.LogEndOffset != 4 {
			t.Fatalf("expired follower could not fetch its missing records: %+v", batch)
		}
		produce()
		fetch(3, 5)
		fetch(2, 4)
		assertState(5, 1, 3) // Offset 4 reaches the previous log end but is below HW.
		fetch(2, 5)
		assertState(5, 1, 2, 3)
		produce()
		fetch(3, 6)
		assertState(5, 1, 2, 3) // The rejoined follower participates in commits again.
		fetch(2, 6)
		assertState(6, 1, 2, 3)

		produce()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		assertState(7, 1) // The leader can commit with no followers in ISR.
		produce()
		assertState(8, 1)
	})
}
