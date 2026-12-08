package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

func metadata(ctx context.Context, mc *transport.HTTPControllerClient) (broker.ClusterMetadata, map[broker.BrokerID]broker.BrokerInfo, error) {
	m, err := mc.Metadata(ctx)
	if err != nil {
		return m, nil, err
	}
	byID := make(map[broker.BrokerID]broker.BrokerInfo)
	for _, b := range m.Brokers {
		if _, ok := byID[b.ID]; ok {
			return m, nil, client.ErrInvalidMetadata
		}
		addr, err := transport.NormalizeAddress(b.Addr)
		if err != nil {
			return m, nil, err
		}
		b.Addr = addr
		byID[b.ID] = b
	}
	seen := make(map[broker.TopicPartition]bool)
	counts := make(map[string]int)
	for _, p := range m.Partitions {
		if _, ok := byID[p.Leader]; !ok || seen[p.TopicPartition] || strings.TrimSpace(p.Topic) == "" || p.Partition < 0 {
			return m, nil, client.ErrInvalidMetadata
		}
		seen[p.TopicPartition] = true
		counts[p.Topic]++
	}
	for topic, count := range counts {
		for i := 0; i < count; i++ {
			if !seen[broker.TopicPartition{Topic: topic, Partition: i}] {
				return m, nil, client.ErrInvalidMetadata
			}
		}
	}
	sort.Slice(m.Brokers, func(i, j int) bool { return m.Brokers[i].ID < m.Brokers[j].ID })
	sort.Slice(m.Partitions, func(i, j int) bool {
		a, b := m.Partitions[i], m.Partitions[j]
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		return a.Partition < b.Partition
	})
	return m, byID, nil
}

type stateSnapshot struct {
	partitions map[broker.TopicPartition]broker.PartitionState
	err        error
}

func readState(ctx context.Context, bc *transport.HTTPBrokerClient, target broker.BrokerInfo) stateSnapshot {
	states, err := bc.State(ctx, target)
	s := stateSnapshot{partitions: make(map[broker.TopicPartition]broker.PartitionState), err: err}
	if err != nil {
		return s
	}
	for _, p := range states {
		if p.HighWatermark != nil && (*p.HighWatermark < 0 || *p.HighWatermark > p.LogEndOffset) {
			s.err = client.ErrInvalidMetadata
			return s
		}
		if _, ok := s.partitions[p.TopicPartition]; ok || p.LogEndOffset < 0 || p.Partition < 0 || p.Topic == "" {
			s.err = client.ErrInvalidMetadata
			return s
		}
		s.partitions[p.TopicPartition] = p
	}
	return s
}
func describe(ctx context.Context, mc *transport.HTTPControllerClient, bc *transport.HTTPBrokerClient, out, diag *output) error {
	m, byID, err := metadata(ctx, mc)
	if err != nil {
		return err
	}
	states := make(map[broker.BrokerID]stateSnapshot)
	var failures []error
	for _, b := range m.Brokers {
		s := readState(ctx, bc, byID[b.ID])
		states[b.ID] = s
		if s.err != nil {
			diag.printf("broker %d: %v\n", b.ID, s.err)
			failures = append(failures, s.err)
		}
	}
	out.printf("TOPIC\tPARTITION\tBROKER\tADDR\tLEO\tHW\tREPLICAS\n")
	assigned := make(map[broker.BrokerID]bool)
	for _, p := range m.Partitions {
		replicaIDs := p.Replicas
		if len(replicaIDs) == 0 {
			replicaIDs = []broker.BrokerID{p.Leader}
		}
		replicas := make([]string, 0, len(replicaIDs))
		for _, id := range replicaIDs {
			assigned[id] = true
			replicas = append(replicas, strconv.Itoa(int(id)))
		}
		s := states[p.Leader]
		leo, hw := "unavailable", "unavailable"
		if s.err == nil {
			if end, ok := s.partitions[p.TopicPartition]; ok {
				leo = fmt.Sprint(end.LogEndOffset)
				if end.HighWatermark != nil {
					hw = fmt.Sprint(*end.HighWatermark)
				}
			} else {
				leo = "missing"
				failures = append(failures, fmt.Errorf("broker %d missing %s", p.Leader, p.TopicPartition))
			}
		}
		out.printf("%q\t%d\t%d\t%q\t%s\t%s\t%s\n", p.Topic, p.Partition, p.Leader, byID[p.Leader].Addr, leo, hw, strings.Join(replicas, ","))
	}
	for _, b := range m.Brokers {
		if !assigned[b.ID] {
			status := "no published partitions"
			if states[b.ID].err != nil {
				status += "; unavailable"
			}
			out.printf("broker %d\t%q\t%s\n", b.ID, b.Addr, status)
		}
	}
	return errors.Join(append(failures, out.err)...)
}
func dump(ctx context.Context, id broker.BrokerID, mc *transport.HTTPControllerClient, bc *transport.HTTPBrokerClient, out, diag *output) error {
	_, byID, err := metadata(ctx, mc)
	if err != nil {
		return err
	}
	target, ok := byID[id]
	if !ok {
		return fmt.Errorf("unknown broker %d", id)
	}
	s := readState(ctx, bc, target)
	if s.err != nil {
		return s.err
	}
	tps := make([]broker.TopicPartition, 0, len(s.partitions))
	for tp := range s.partitions {
		tps = append(tps, tp)
	}
	sortTPs(tps)
	out.header()
	var failures []error
	for _, tp := range tps {
		end := s.partitions[tp].LogEndOffset
		out.printf("partition %q/%d broker=%d LEO=%d\n", tp.Topic, tp.Partition, id, end)
		for offset := int64(0); offset < end; {
			if ctx.Err() != nil {
				return errors.Join(append(failures, ctx.Err())...)
			}
			limit := int(min(int64(100), end-offset))
			result, err := bc.LocalFetch(ctx, target, tp, offset, limit)
			if err == nil {
				err = result.Validate(offset, limit)
				if err == nil && result.LogEndOffset < end {
					err = fmt.Errorf("%s: local log shrank below %d: %w", tp, end, broker.ErrOffsetOutOfRange)
				}
			}
			if err != nil {
				diag.printf("dump %s: %v\n", tp, err)
				failures = append(failures, err)
				break
			}
			for _, r := range result.Records {
				out.storedRecord(tp, id, r)
			}
			if out.err != nil {
				return out.err
			}
			offset += int64(len(result.Records))
		}
	}
	return errors.Join(append(failures, out.err)...)
}
func sortTPs(tps []broker.TopicPartition) {
	sort.Slice(tps, func(i, j int) bool {
		if tps[i].Topic != tps[j].Topic {
			return tps[i].Topic < tps[j].Topic
		}
		return tps[i].Partition < tps[j].Partition
	})
}
