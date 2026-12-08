package experiment

import (
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

// Exercise the broker command, including rediscovery of a recovered follower.
func TestPullReplication(t *testing.T) {
	binary := testBinary(t)
	bc, err := transport.NewHTTPBrokerClient(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c, err := controller.New(bc)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(transport.NewControllerServer(c))
	defer server.Close()
	mc, err := transport.NewHTTPControllerClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	procs := make(map[broker.BrokerID]*child)
	for id := broker.BrokerID(1); id <= 3; id++ {
		slot, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := slot.Addr().String()
		if err := slot.Close(); err != nil {
			t.Fatal(err)
		}
		procs[id] = storageProcess(t, binary, dir, addr, server.URL, id, 0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tp := broker.TopicPartition{Topic: "replication"}
	if err := mc.CreateTopic(ctx, tp.Topic, 1, 3); err != nil {
		t.Fatal(err)
	}
	m, err := mc.Metadata(ctx)
	if err != nil || len(m.Partitions) != 1 || len(m.Partitions[0].Replicas) != 3 {
		t.Fatalf("placement: %+v, %v", m, err)
	}
	byID := make(map[broker.BrokerID]broker.BrokerInfo)
	for _, b := range m.Brokers {
		byID[b.ID] = b
	}
	placement := m.Partitions[0]
	leader := byID[placement.Leader]
	restarting := byID[placement.Replicas[1]]
	produce := func(start, end int) {
		t.Helper()
		for i := start; i < end; i++ {
			offset, err := bc.Produce(ctx, leader, tp, fmt.Sprint(i), fmt.Sprintf("value-%d", i))
			if err != nil || offset != int64(i) {
				t.Fatalf("produce %d: got offset %d, error %v", i, offset, err)
			}
		}
	}
	readReplica := func(b broker.BrokerInfo, count int) []broker.Record {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			r, err := bc.LocalFetch(ctx, b, tp, 0, count)
			if err == nil && r.LogEndOffset == int64(count) && len(r.Records) == count {
				return r.Records
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("broker %d: wanted %d records, got %d, LEO %d, error %v", b.ID, count, len(r.Records), r.LogEndOffset, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	produce(0, 256)
	readReplica(restarting, 256)
	if err := procs[restarting.ID].stop(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	produce(256, 1000)
	storageProcess(t, binary, dir, strings.TrimPrefix(restarting.Addr, "http://"), server.URL, restarting.ID, 1)
	want := readReplica(leader, 1000)
	for i, record := range want {
		if record.Offset != int64(i) || record.Key != fmt.Sprint(i) || record.Value != fmt.Sprintf("value-%d", i) {
			t.Fatalf("unexpected leader record at %d: %+v", i, record)
		}
	}
	for _, id := range placement.Replicas[1:] {
		for i, got := range readReplica(byID[id], 1000) {
			if got != want[i] {
				t.Fatalf("broker %d offset %d: got %+v, want %+v", id, i, got, want[i])
			}
		}
	}
}
