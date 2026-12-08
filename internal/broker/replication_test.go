package broker

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

type replicaFetchFunc func(context.Context, BrokerInfo, TopicPartition, int64, int) (FetchResult, error)

func (f replicaFetchFunc) ReplicaFetch(ctx context.Context, b BrokerInfo, _ BrokerID, tp TopicPartition, from int64, max int) (FetchResult, error) {
	return f(ctx, b, tp, from, max)
}

type replicationMetadataFunc func(context.Context) (ClusterMetadata, error)

func (f replicationMetadataFunc) Metadata(ctx context.Context) (ClusterMetadata, error) {
	return f(ctx)
}

func TestReplicaRetryAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &Broker{ID: 2}
		tp := TopicPartition{Topic: "orders"}
		leader := BrokerInfo{ID: 1, Addr: "leader"}
		m := PartitionMetadata{TopicPartition: tp, Leader: 1, Replicas: []BrokerID{1, 2}}
		if err := b.AssignPartition(m); err != nil {
			t.Fatal(err)
		}
		calls := 0
		metadata := replicationMetadataFunc(func(context.Context) (ClusterMetadata, error) {
			calls++
			if calls > 2 {
				return ClusterMetadata{}, errors.New("controller offline")
			}
			return ClusterMetadata{Brokers: []BrokerInfo{leader}, Partitions: []PartitionMetadata{m}}, nil
		})
		var offsets []int64
		records := []Record{{Offset: 0, Timestamp: 5, Value: "one"}, {Offset: 1, Timestamp: 3, Value: "two"}}
		fetcher := replicaFetchFunc(func(ctx context.Context, target BrokerInfo, gotTP TopicPartition, offset int64, max int) (FetchResult, error) {
			if target != leader || gotTP != tp || max != replicaBatchSize {
				t.Errorf("unexpected fetch: %+v %s max=%d", target, gotTP, max)
			}
			offsets = append(offsets, offset)
			switch len(offsets) {
			case 1:
				return FetchResult{}, errors.New("leader offline")
			case 2:
				// A gap invalidates the whole batch, including its first record.
				return FetchResult{Records: []Record{{Offset: 0, Value: "bad"}, {Offset: 2}}, LogEndOffset: 3}, nil
			case 3:
				return FetchResult{Records: records[:1], LogEndOffset: 2}, nil
			case 4:
				return FetchResult{Records: records[1:], LogEndOffset: 2}, nil
			default:
				<-ctx.Done()
				return FetchResult{}, ctx.Err()
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			b.RunReplication(ctx, metadata, fetcher, slog.New(slog.DiscardHandler))
		}()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		cancel()
		<-done
		if calls < 3 || !slices.Equal(offsets, []int64{0, 0, 0, 1, 2}) {
			t.Fatalf("metadata calls %d, fetch offsets %v", calls, offsets)
		}
		got, err := b.Fetch(tp, 0, 3)
		if err != nil || !slices.Equal(got, records) {
			t.Fatalf("got %+v, %v; want %+v", got, err, records)
		}
	})
}
