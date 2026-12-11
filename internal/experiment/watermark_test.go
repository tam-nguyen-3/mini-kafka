package experiment

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

func TestHighWatermarkWithSlowFollower(t *testing.T) {
	bc, err := transport.NewHTTPBrokerClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := controller.New(bc)
	if err != nil {
		t.Fatal(err)
	}
	cs := httptest.NewServer(transport.NewControllerServer(ctl))
	defer cs.Close()
	mc, err := transport.NewHTTPControllerClient(cs.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	var armed atomic.Bool
	held, release := make(chan struct{}, 1), make(chan struct{})
	gateSlowFollower := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if armed.Load() && r.URL.Path == "/replica-fetch" && r.URL.Query().Get("followerId") == "2" {
				select {
				case held <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				case <-ctx.Done():
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
	nodes := make([]broker.BrokerInfo, 3)
	var leader *broker.Broker
	for i := range nodes {
		b := &broker.Broker{ID: broker.BrokerID(i + 1), ReplicaLagTimeout: 2 * time.Second}
		handler := transport.NewBrokerServer(b)
		if b.ID == 1 {
			leader = b
			handler = gateSlowFollower(handler)
		}
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		nodes[i] = broker.BrokerInfo{ID: b.ID, Addr: server.URL}
		if err := mc.RegisterBroker(ctx, b.ID, server.URL); err != nil {
			t.Fatal(err)
		}
		if b.ID != 1 {
			workers.Go(func() { b.RunReplication(ctx, mc, bc, slog.New(slog.DiscardHandler)) })
		}
	}
	tp := broker.TopicPartition{Topic: "slow-follower"}
	if err := mc.CreateTopic(ctx, tp.Topic, 1, 3); err != nil {
		t.Fatal(err)
	}
	produce := func(start, end int) {
		t.Helper()
		for i := start; i < end; i++ {
			offset, err := bc.Produce(ctx, nodes[0], tp, fmt.Sprint(i), fmt.Sprintf("record-%d", i))
			if err != nil || offset != int64(i) {
				t.Fatalf("append %d: offset %d, error %v", i, offset, err)
			}
		}
	}
	await := func(target broker.BrokerInfo, leo int64, hw *int64, isr ...broker.BrokerID) {
		t.Helper()
		for {
			state, err := bc.State(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			if len(state) == 1 && state[0].LogEndOffset == leo &&
				(hw == nil || (state[0].HighWatermark != nil && *state[0].HighWatermark == *hw)) &&
				(len(isr) == 0 || slices.Equal(state[0].ISR, isr)) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("broker %d: last state %+v", target.ID, state)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	produce(0, 256)
	await(nodes[0], 256, new(int64(256)))
	armed.Store(true)
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("slow follower never reached gate")
	}
	produce(256, 1000)
	await(nodes[2], 1000, nil)
	await(nodes[0], 1000, new(int64(256)), 1, 2, 3)
	prefix, err := bc.Fetch(ctx, nodes[0], tp, 250, 1000)
	if err != nil || len(prefix.Records) != 6 || prefix.Records[5].Offset != 255 {
		t.Fatalf("boundary fetch %+v: %v", prefix, err)
	}
	all, err := bc.LocalFetch(ctx, nodes[0], tp, 0, 1000)
	if err != nil || len(all.Records) != 1000 || all.Records[999].Offset != 999 {
		t.Fatalf("leader records %d: %v", len(all.Records), err)
	}
	consumer, err := client.NewConsumer(mc, bc)
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Assign(ctx, tp); err != nil {
		t.Fatal(err)
	}
	if err := consumer.Seek(ctx, tp, 256); err != nil {
		t.Fatal(err)
	}
	poll, err := consumer.Poll(ctx, 1000)
	if err != nil || len(poll.Records) != 0 || len(poll.PartitionErrors) != 0 {
		t.Fatalf("uncommitted poll: %+v %v", poll, err)
	}
	// Start the leader's sweep after observing the stall so the assertions
	// before expiration do not depend on how fast the HTTP appends run.
	workers.Go(func() { leader.RunReplication(ctx, mc, bc, slog.New(slog.DiscardHandler)) })
	await(nodes[0], 1000, new(int64(1000)), 1, 3)
	poll, err = consumer.Poll(ctx, 1000)
	if err != nil || len(poll.Records) != 744 || len(poll.PartitionErrors) != 0 {
		t.Fatalf("resumed poll: count %d, errors %+v %v", len(poll.Records), poll.PartitionErrors, err)
	}
	for i, r := range poll.Records {
		if r.Record != all.Records[256+i] {
			t.Fatalf("resumed consumer record %d: %+v", i, r)
		}
	}
	close(release)
	await(nodes[0], 1000, new(int64(1000)), 1, 2, 3)
	for _, node := range nodes[1:] {
		got, err := bc.LocalFetch(ctx, node, tp, 0, 1000)
		if err != nil || !slices.Equal(got.Records, all.Records) {
			t.Fatalf("broker %d differed from leader: %v", node.ID, err)
		}
	}
}
