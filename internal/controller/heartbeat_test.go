package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

func TestBrokerHeartbeatTimeoutAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newController(t, clientFunc(noop))
		register := func() string {
			t.Helper()
			session, err := c.RegisterBrokerSession(1, "broker-1")
			if err != nil || session == "" {
				t.Fatalf("register broker: session set=%t err=%v", session != "", err)
			}
			return session
		}
		assertOnline := func(want bool) {
			t.Helper()
			got := c.BrokerStatuses()
			if len(got) != 1 || got[0].ID != 1 || got[0].Online != want {
				t.Fatalf("broker status: %+v, want online=%t", got, want)
			}
		}
		heartbeat := func(session string) {
			t.Helper()
			if err := c.Heartbeat(1, session); err != nil {
				t.Fatal(err)
			}
		}

		session := register()
		time.Sleep(BrokerHeartbeatTimeout - time.Millisecond)
		assertOnline(true)
		heartbeat(session)
		time.Sleep(BrokerHeartbeatTimeout - time.Millisecond)
		assertOnline(true)
		time.Sleep(time.Millisecond)
		assertOnline(false)
		if got := c.Metadata().Brokers; len(got) != 1 || got[0].Addr != "broker-1" {
			t.Fatalf("offline broker lost its address: %+v", got)
		}
		heartbeat(session)
		assertOnline(true)

		newSession := register()
		time.Sleep(BrokerHeartbeatTimeout)
		if err := c.Heartbeat(1, session); !errors.Is(err, ErrStaleBrokerSession) {
			t.Fatalf("previous session: %v", err)
		}
		assertOnline(false)
		heartbeat(newSession)
		assertOnline(true)
	})
}

func TestPlacementUsesOnlineBrokers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		interrupted := errors.New("assignment interrupted")
		var calls []assignmentCall
		failPending := true
		c := newController(t, clientFunc(func(_ context.Context, target broker.BrokerInfo, placement broker.PartitionMetadata) error {
			calls = append(calls, assignmentCall{target: target, tp: placement.TopicPartition})
			if failPending && placement.Topic == "pending" && target.ID == 2 {
				failPending = false
				return interrupted
			}
			return nil
		}))
		sessions := make(map[broker.BrokerID]string)
		for _, id := range []broker.BrokerID{3, 1, 2} {
			session, err := c.RegisterBrokerSession(id, fmt.Sprintf("broker-%d", id))
			if err != nil {
				t.Fatal(err)
			}
			sessions[id] = session
		}
		create := func(name string, count, factor int) error {
			return c.CreateTopic(t.Context(), name, count, factor)
		}
		if err := create("existing", 1, 3); err != nil {
			t.Fatal(err)
		}
		if err := create("pending", 1, 3); !errors.Is(err, interrupted) {
			t.Fatalf("initial topic assignment: %v", err)
		}
		time.Sleep(BrokerHeartbeatTimeout)
		before := len(calls)
		if err := create("zero-online", 1, 1); !errors.Is(err, ErrInsufficientBrokers) || len(calls) != before {
			t.Fatalf("new topic with zero online brokers: %v, calls=%v", err, calls[before:])
		}
		for _, id := range []broker.BrokerID{1, 3} {
			if err := c.Heartbeat(id, sessions[id]); err != nil {
				t.Fatal(err)
			}
		}
		if err := create("rf1", 3, 1); err != nil {
			t.Fatal(err)
		}
		if err := create("rf2", 2, 2); err != nil {
			t.Fatal(err)
		}
		before = len(calls)
		if err := create("rf3", 1, 3); !errors.Is(err, ErrInsufficientBrokers) || len(calls) != before {
			t.Fatalf("RF=3 with two online brokers: %v, calls=%v", err, calls[before:])
		}
		if err := create("pending", 1, 3); err != nil {
			t.Fatalf("retry original placement: %v", err)
		}
		if err := c.Heartbeat(2, sessions[2]); err != nil {
			t.Fatal(err)
		}
		if err := create("rf3", 1, 3); err != nil {
			t.Fatalf("RF=3 after broker recovery: %v", err)
		}
		want := map[string][][]broker.BrokerID{
			"existing": {{1, 2, 3}},
			"pending":  {{1, 2, 3}},
			"rf1":      {{1}, {3}, {1}},
			"rf2":      {{1, 3}, {3, 1}},
			"rf3":      {{1, 2, 3}},
		}
		partitions := c.Metadata().Partitions
		if len(partitions) != 8 {
			t.Fatalf("expected eight published partitions, got %+v", partitions)
		}
		for _, p := range partitions {
			group := want[p.Topic]
			if p.Partition >= len(group) || !slices.Equal(p.Replicas, group[p.Partition]) ||
				p.Leader != group[p.Partition][0] {
				t.Fatalf("unexpected placement for %s: leader=%d replicas=%v", p.TopicPartition, p.Leader, p.Replicas)
			}
		}
	})
}
