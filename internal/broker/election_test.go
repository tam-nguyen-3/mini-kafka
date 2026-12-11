package broker

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

type leadershipFunc func(context.Context, LeadershipRequest) (LeadershipState, error)

func (f leadershipFunc) SyncLeadership(ctx context.Context, req LeadershipRequest) (LeadershipState, error) {
	return f(ctx, req)
}

func TestDelayedLeaseResponseDoesNotGrantAuthority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &Broker{ID: 1}
		tp := TopicPartition{Topic: "delayed-lease"}
		placement := singleReplica(tp, b.ID)
		placement.Epoch = 1
		if err := b.AssignPartition(placement); err != nil {
			t.Fatal(err)
		}
		b.ConfigureLeadership(leadershipFunc(func(context.Context, LeadershipRequest) (LeadershipState, error) {
			time.Sleep(LeaderLeaseDuration)
			return LeadershipState{Placement: placement, Lease: true}, nil
		}), "session")
		if _, err := b.Produce(tp, "", "must be fenced"); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("produce with a delayed lease response: %v", err)
		}
		if state := b.State()[0]; state.LogEndOffset != 0 {
			t.Fatalf("expired response allowed an append: %+v", state)
		}
	})
}

func TestElectionTruncatesPersistentTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "partition.log")
	log, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err := log.Append("", "committed"); err != nil {
		t.Fatal(err)
	}
	want, _ := log.prefix(1)
	if _, err := log.Append("", "old tail"); err != nil {
		t.Fatal(err)
	}
	if err := log.truncate(1); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok := reopened.prefix(1); !ok || got != want || reopened.NextOffset() != 1 {
		t.Fatalf("recovered prefix: %+v LEO=%d", got, reopened.NextOffset())
	}
	record, err := reopened.Append("", "new tail")
	if err != nil || record.Offset != 1 {
		t.Fatalf("append after truncation: %+v %v", record, err)
	}
}
