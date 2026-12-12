package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
)

type localGroupClients struct {
	controller *Controller
	broker     *broker.Broker
}

func (l localGroupClients) Metadata(context.Context) (broker.ClusterMetadata, error) {
	return l.controller.Metadata(), nil
}

func (l localGroupClients) Fetch(_ context.Context, _ broker.BrokerInfo, tp broker.TopicPartition, offset int64, limit int) (broker.FetchResult, error) {
	return l.broker.ConsumerFetch(tp, offset, limit)
}

func TestTwoConsumerGroupHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		b := &broker.Broker{ID: 1}
		c := newController(t, clientFunc(func(_ context.Context, _ broker.BrokerInfo, p broker.PartitionMetadata) error {
			return b.AssignPartition(p)
		}), b.ID)
		tp := broker.TopicPartition{Topic: "orders", Partition: 0}
		if err := c.CreateTopic(ctx, tp.Topic, 1, 1); err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{"first", "replayed"} {
			if _, err := b.Produce(tp, "", value); err != nil {
				t.Fatal(err)
			}
		}
		local := localGroupClients{controller: c, broker: b}
		newConsumer := func() *client.Consumer {
			t.Helper()
			consumer, err := client.NewConsumer(local, local)
			if err != nil {
				t.Fatal(err)
			}
			return consumer
		}
		a, bConsumer := newConsumer(), newConsumer()
		const group = "workers"
		syncMember := func(member string, consumer *client.Consumer, want ...GroupPartition) string {
			t.Helper()
			state, err := c.SyncGroup(GroupSyncRequest{Group: group, Topic: tp.Topic, Member: member})
			if err != nil || state.Generation == "" || !slices.Equal(state.Partitions, want) {
				t.Fatalf("sync %s = %+v, %v; want partitions %+v", member, state, err, want)
			}
			var assigned []broker.TopicPartition
			for _, p := range state.Partitions {
				assigned = append(assigned, broker.TopicPartition{Topic: tp.Topic, Partition: p.Partition})
			}
			if err := consumer.Assign(ctx, assigned...); err != nil {
				t.Fatal(err)
			}
			for i, p := range state.Partitions {
				if err := consumer.Seek(ctx, assigned[i], p.NextOffset); err != nil {
					t.Fatal(err)
				}
			}
			return state.Generation
		}
		read := func(consumer *client.Consumer, offset int64, value string) {
			t.Helper()
			result, err := consumer.Poll(ctx, 1)
			if err != nil || len(result.PartitionErrors) != 0 || len(result.Records) != 1 {
				t.Fatalf("poll: %+v, %v", result, err)
			}
			if r := result.Records[0]; r.TopicPartition != tp || r.Offset != offset || r.Value != value {
				t.Fatalf("record = %+v, want %s offset %d value %q", r, tp, offset, value)
			}
		}
		commit := func(member, generation string, next int64) error {
			return c.CommitGroup(GroupCommitRequest{Group: group, Member: member, Generation: generation,
				GroupPartition: GroupPartition{Partition: 0, NextOffset: next}})
		}

		initial := syncMember("a", a, GroupPartition{Partition: 0, NextOffset: 0})
		read(a, 0, "first")
		if err := commit("a", initial, 1); err != nil {
			t.Fatal(err)
		}
		joined := syncMember("b", bConsumer)
		if joined == initial {
			t.Fatal("joining member B did not change the generation")
		}
		if err := commit("b", joined, 2); !errors.Is(err, ErrGroupPartitionNotOwned) {
			t.Fatalf("commit by waiting member: %v", err)
		}
		if got := syncMember("a", a, GroupPartition{Partition: 0, NextOffset: 1}); got != joined {
			t.Fatalf("renewing A changed the generation to %s, want %s", got, joined)
		}
		read(a, 1, "replayed")

		time.Sleep(GroupSessionTimeout / 2)
		syncMember("b", bConsumer)
		time.Sleep(GroupSessionTimeout / 2)
		// Commit must detect expiry even before another member syncs.
		if err := commit("a", joined, 2); !errors.Is(err, ErrStaleGroupGeneration) {
			t.Fatalf("late commit by expired A: %v", err)
		}
		handoff := syncMember("b", bConsumer, GroupPartition{Partition: 0, NextOffset: 1})
		if handoff == joined {
			t.Fatal("handoff did not change the generation")
		}
		read(bConsumer, 1, "replayed")
		for range 2 {
			if err := commit("b", handoff, 2); err != nil {
				t.Fatal(err)
			}
		}
		if err := commit("b", handoff, 1); !errors.Is(err, ErrGroupOffsetRegression) {
			t.Fatalf("regressive commit: %v", err)
		}
		time.Sleep(GroupSessionTimeout)
		// Even after the whole group expires, the last commit must survive.
		syncMember("a", a, GroupPartition{Partition: 0, NextOffset: 2})
	})
}
