package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

type electionSyncFunc func(context.Context, broker.LeadershipRequest) (broker.LeadershipState, error)

func (f electionSyncFunc) SyncLeadership(ctx context.Context, req broker.LeadershipRequest) (broker.LeadershipState, error) {
	return f(ctx, req)
}

type electionFetchFunc func(context.Context, broker.BrokerInfo, broker.BrokerID, broker.TopicPartition, broker.ReplicaReport, int64, int) (broker.FetchResult, error)

func (f electionFetchFunc) ReplicaFetchAtEpoch(ctx context.Context, target broker.BrokerInfo, follower broker.BrokerID, tp broker.TopicPartition, report broker.ReplicaReport, offset int64, count int) (broker.FetchResult, error) {
	return f(ctx, target, follower, tp, report, offset, count)
}

func TestLeaderFailoverAndLeaseExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := &broker.Broker{ID: 1}, &broker.Broker{ID: 2}
		brokers := map[broker.BrokerID]*broker.Broker{1: first, 2: second}
		c := newController(t, clientFunc(func(_ context.Context, target broker.BrokerInfo, p broker.PartitionMetadata) error {
			return brokers[target.ID].AssignPartition(p)
		}))
		c.LeaderElection = true
		sessions := make(map[broker.BrokerID]string)
		for id := range brokers {
			session, err := c.RegisterBrokerSession(id, fmt.Sprint(id))
			if err != nil {
				t.Fatal(err)
			}
			sessions[id] = session
		}
		tp := broker.TopicPartition{Topic: "election"}
		if err := c.CreateTopic(t.Context(), tp.Topic, 1, 2); err != nil {
			t.Fatal(err)
		}
		var cut atomic.Bool
		control := electionSyncFunc(func(_ context.Context, req broker.LeadershipRequest) (broker.LeadershipState, error) {
			if cut.Load() && req.BrokerID == first.ID {
				return broker.LeadershipState{}, errors.New("controller link cut")
			}
			return c.SyncLeadership(req)
		})
		fetcher := electionFetchFunc(func(_ context.Context, target broker.BrokerInfo, follower broker.BrokerID, tp broker.TopicPartition, report broker.ReplicaReport, offset int64, count int) (broker.FetchResult, error) {
			return brokers[target.ID].ReplicaFetchAtEpoch(tp, follower, report, offset, count)
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		for id, b := range brokers {
			b.ConfigureLeadership(control, sessions[id])
			go b.RunLeadership(ctx, fetcher, slog.New(slog.DiscardHandler))
		}
		produce := func(b *broker.Broker, value string, want int64) {
			t.Helper()
			writeCtx, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			if offset, err := b.ProduceAll(writeCtx, tp, "", value); err != nil || offset != want {
				t.Fatalf("produce on broker %d: offset=%d error=%v", b.ID, offset, err)
			}
		}
		produce(first, "committed before failover", 0)
		cut.Store(true)
		if offset, err := first.Produce(tp, "", "uncommitted tail"); err != nil || offset != 1 {
			t.Fatalf("append before lease expiry: %d %v", offset, err)
		}
		before, err := first.ConsumerFetch(tp, 0, 10)
		if err != nil || before.LogEndOffset != 2 || *before.HighWatermark != 1 || len(before.Records) != 1 {
			t.Fatalf("unapproved append became visible: %+v %v", before, err)
		}

		time.Sleep(broker.LeaderLeaseDuration + 100*time.Millisecond)
		if leader := c.Metadata().Partitions[0].Leader; leader != first.ID {
			t.Fatalf("controller moved leadership before heartbeat timeout: %d", leader)
		}
		if _, err := first.Produce(tp, "", "stale write"); !errors.Is(err, broker.ErrNotLeader) {
			t.Fatalf("reachable former leader after lease expiry: %v", err)
		}
		if end := first.State()[0].LogEndOffset; end != 2 {
			t.Fatalf("stale write changed log end: %d", end)
		}
		if err := c.Heartbeat(second.ID, sessions[second.ID]); err != nil {
			t.Fatal(err)
		}
		time.Sleep(BrokerHeartbeatTimeout - broker.LeaderLeaseDuration)
		synctest.Wait()
		p := c.Metadata().Partitions[0]
		if p.Leader != second.ID || p.Epoch != 2 || p.Unavailable {
			t.Fatalf("elected partition: %+v", p)
		}
		visible, err := second.ConsumerFetch(tp, 0, 10)
		if err != nil || visible.LogEndOffset != 1 || *visible.HighWatermark != 1 ||
			len(visible.Records) != 1 || visible.Records[0].Value != "committed before failover" {
			t.Fatalf("committed prefix after failover: %+v %v", visible, err)
		}
		if _, err := second.ReplicaFetchAtEpoch(tp, first.ID, broker.ReplicaReport{Epoch: 1}, 0, 1); !errors.Is(err, broker.ErrNotLeader) {
			t.Fatalf("replica fetch from an old epoch: %v", err)
		}
		produce(second, "committed after failover", 1)

		cut.Store(false)
		if err := c.Heartbeat(first.ID, sessions[first.ID]); err != nil {
			t.Fatal(err)
		}
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		got, err := first.Fetch(tp, 0, 10)
		if err != nil || len(got) != 2 || got[0].Value != "committed before failover" || got[1].Value != "committed after failover" {
			t.Fatalf("old leader after rejoin: %+v %v", got, err)
		}
	})
}

func TestElectionWaitsForMatchingCommittedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newController(t, clientFunc(noop))
		c.LeaderElection = true
		tp := broker.TopicPartition{Topic: "unavailable"}
		first, err := c.RegisterBrokerSession(1, "one")
		if err != nil {
			t.Fatal(err)
		}
		second, err := c.RegisterBrokerSession(2, "two")
		if err != nil {
			t.Fatal(err)
		}
		if err := c.CreateTopic(t.Context(), tp.Topic, 1, 2); err != nil {
			t.Fatal(err)
		}
		sync := func(id broker.BrokerID, session string, proof, proposal *broker.CommitPoint) broker.LeadershipState {
			t.Helper()
			state, err := c.SyncLeadership(broker.LeadershipRequest{
				TopicPartition: tp, BrokerID: id, Session: session, Epoch: 1, Proof: proof, Proposal: proposal,
			})
			if err != nil {
				t.Fatal(err)
			}
			return state
		}
		empty := broker.CommitPoint{}
		if state := sync(1, first, &empty, nil); !state.Lease {
			t.Fatal("initial leader was denied a lease")
		}
		committed := broker.CommitPoint{Offset: 5, Digest: strings.Repeat("a", 64)}
		if state := sync(1, first, &empty, &committed); state.Committed != committed {
			t.Fatalf("commit not approved: %+v", state)
		}
		time.Sleep(BrokerHeartbeatTimeout)
		if err := c.Heartbeat(2, second); err != nil {
			t.Fatal(err)
		}
		for _, proof := range []*broker.CommitPoint{&empty, {Offset: 5, Digest: strings.Repeat("b", 64)}} {
			state := sync(2, second, proof, nil)
			if !state.Placement.Unavailable || state.Lease || state.Placement.Epoch != 1 {
				t.Fatalf("elected a replica with insufficient proof: %+v", state)
			}
		}
		state := sync(2, second, &committed, nil)
		if state.Placement.Leader != 2 || state.Placement.Epoch != 2 || state.Committed != committed {
			t.Fatalf("matching prefix did not restore the partition: %+v", state)
		}
		if err := c.Heartbeat(1, first); err != nil {
			t.Fatal(err)
		}
		late := broker.CommitPoint{Offset: 6, Digest: strings.Repeat("c", 64)}
		if state := sync(1, first, &committed, &late); state.Lease || state.Committed != committed {
			t.Fatalf("stale leader changed authority or the committed prefix: %+v", state)
		}
	})
}
