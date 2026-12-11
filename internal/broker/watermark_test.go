package broker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestReplicaProgressValidation(t *testing.T) {
	b := &Broker{ID: 1}
	tp := TopicPartition{Topic: "reports"}
	if err := b.AssignPartition(PartitionMetadata{TopicPartition: tp, Leader: 1, Replicas: []BrokerID{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := b.Produce(tp, "", "v"); err != nil {
			t.Fatal(err)
		}
	}
	report := func(id BrokerID, offset int64, limit int, want error) {
		t.Helper()
		_, err := b.ReplicaFetch(tp, id, offset, limit)
		if !errors.Is(err, want) {
			t.Fatalf("report %d/%d/%d: %v", id, offset, limit, err)
		}
	}
	visible := func(hw int64) {
		t.Helper()
		r, err := b.ConsumerFetch(tp, 0, 10)
		if err != nil || r.HighWatermark == nil || *r.HighWatermark != hw || int64(len(r.Records)) != hw {
			t.Fatalf("wanted HW %d, got %+v %v", hw, r, err)
		}
	}
	report(2, 3, 1, nil)
	report(1, 3, 1, ErrReplicaAssignment)
	report(4, 3, 1, ErrReplicaAssignment)
	report(3, 4, 1, ErrOffsetOutOfRange)
	report(3, 3, 0, ErrInvalidMaxRecords)
	if _, err := b.FetchWithLEO(tp, 3, 1); err != nil {
		t.Fatal(err)
	}
	visible(0)
	report(3, 2, 1, nil)
	visible(2)
	// A follower that loses its suffix must catch up again.
	report(2, 1, 1, nil)
	report(3, 3, 1, nil)
	visible(2)
	r, err := b.ConsumerFetch(tp, 3, 1)
	if err != nil || len(r.Records) != 0 || r.ValidateCommitted(3, 1) != nil {
		t.Fatalf("poll above HW: %+v, %v", r, err)
	}
	report(2, 3, 1, nil)
	visible(3)
}

func TestRecoverPeriodicWatermark(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		b, err := NewPersistentWithClock(1, dir, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		tp := TopicPartition{Topic: "checkpoint"}
		placement := PartitionMetadata{TopicPartition: tp, Leader: 1, Replicas: []BrokerID{1, 2, 3}}
		if err := b.AssignPartition(placement); err != nil {
			t.Fatal(err)
		}
		commit := func(start, end int) {
			t.Helper()
			for i := start; i < end; i++ {
				if _, err := b.Produce(tp, "", "v"); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range placement.Replicas[1:] {
				if _, err := b.ReplicaFetch(tp, id, int64(end), 1); err != nil {
					t.Fatal(err)
				}
			}
		}
		commit(0, 256)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go b.RunCheckpoints(ctx, slog.New(slog.DiscardHandler))
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		commit(256, 1000)
		cancel()
		synctest.Wait()
		// Simulate abrupt exit: release the log descriptor without running
		// broker shutdown, which would overwrite the periodic checkpoint.
		if err := b.partitions[tp].Close(); err != nil {
			t.Fatal(err)
		}
		recovered, err := NewPersistentWithClock(1, dir, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := recovered.ConsumerFetch(tp, 0, 1); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("unassigned read: %v", err)
		}
		if err := recovered.RestoreMetadata(ClusterMetadata{Partitions: []PartitionMetadata{placement}}); err != nil {
			t.Fatal(err)
		}
		for _, id := range []BrokerID{2, 3} {
			r, err := recovered.ConsumerFetch(tp, 0, 1000)
			if err != nil || len(r.Records) != 256 || *r.HighWatermark != 256 || r.LogEndOffset != 1000 {
				t.Fatalf("recovered prefix: HW %v LEO %d count %d error %v", r.HighWatermark, r.LogEndOffset, len(r.Records), err)
			}
			if _, err := recovered.ReplicaFetch(tp, id, 1000, 1); err != nil {
				t.Fatal(err)
			}
		}
		r, err := recovered.ConsumerFetch(tp, 256, 1000)
		if err != nil || len(r.Records) != 744 || *r.HighWatermark != 1000 {
			t.Fatalf("reconfirmed suffix: %d %v", len(r.Records), err)
		}
		if err := recovered.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewPersistentWithClock(1, dir, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		if err := reopened.AssignPartition(placement); err != nil {
			t.Fatal(err)
		}
		if state := reopened.State(); *state[0].HighWatermark != 1000 {
			t.Fatalf("final checkpoint: %+v", state)
		}
	})
}

func TestInvalidWatermarkCheckpoint(t *testing.T) {
	for _, data := range []string{`{`, `{"version":1,"partitions":[{"topic":"x","partition":0,"highWatermark":1}]}`, `{"version":1,"partitions":[{"topic":"x","highWatermark":0}]}`} {
		dir := t.TempDir()
		b, err := NewPersistentWithClock(1, dir, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.AssignPartition(singleReplica(TopicPartition{Topic: "x"}, 1)); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(b.dataDir, checkpointName)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewPersistentWithClock(1, dir, time.Now); !errors.Is(err, ErrStorage) {
			t.Fatalf("accepted checkpoint %q: %v", data, err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != data {
			t.Fatalf("failed recovery changed checkpoint: %q, %v", got, err)
		}
	}
}
