package controller

import (
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

// GroupSessionTimeout is the maximum time between a member's Sync calls.
const GroupSessionTimeout = 15 * time.Second

var (
	ErrInvalidGroupRequest    = errors.New("invalid group request")
	ErrGroupTopicConflict     = errors.New("group is bound to a different topic")
	ErrStaleGroupGeneration   = errors.New("stale group generation or expired member")
	ErrGroupPartitionNotOwned = errors.New("partition is not assigned to the group member")
	ErrGroupOffsetRegression  = errors.New("group commit would move the offset backward")
)

type GroupSyncRequest struct {
	Group  string `json:"group"`
	Topic  string `json:"topic"`
	Member string `json:"member"`
}

// GroupPartition identifies a partition and its next committed read offset.
type GroupPartition struct {
	Partition  int   `json:"partition"`
	NextOffset int64 `json:"nextOffset"`
}

type GroupSyncResponse struct {
	Generation string           `json:"generation"`
	Partitions []GroupPartition `json:"partitions"`
}

type GroupCommitRequest struct {
	Group      string `json:"group"`
	Member     string `json:"member"`
	Generation string `json:"generation"`
	GroupPartition
}

// consumerGroup is protected by the controller mutex. Partitions are fixed and
// indexed by ID. Progress survives an empty membership.
type consumerGroup struct {
	topic      string
	generation string
	members    map[string]time.Time
	owners     []string
	offsets    []int64
}

// SyncGroup joins or renews a member and returns its current assignment.
func (c *Controller) SyncGroup(req GroupSyncRequest) (GroupSyncResponse, error) {
	if strings.TrimSpace(req.Group) == "" || strings.TrimSpace(req.Member) == "" {
		return GroupSyncResponse{}, fmt.Errorf("%w: group and member are required", ErrInvalidGroupRequest)
	}
	if strings.TrimSpace(req.Topic) == "" {
		return GroupSyncResponse{}, ErrInvalidTopicName
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groups[req.Group]
	if g == nil {
		count := len(c.published[req.Topic])
		if count == 0 {
			return GroupSyncResponse{}, fmt.Errorf("%w: %q", broker.ErrUnknownTopicOrPartition, req.Topic)
		}
		g = &consumerGroup{topic: req.Topic, members: make(map[string]time.Time), owners: make([]string, count), offsets: make([]int64, count)}
		c.groups[req.Group] = g
	}
	if g.topic != req.Topic {
		return GroupSyncResponse{}, fmt.Errorf("%w: %q uses %q", ErrGroupTopicConflict, req.Group, g.topic)
	}

	now := time.Now()
	expired := g.expire(now)
	_, joined := g.members[req.Member]
	g.members[req.Member] = now
	if expired || !joined {
		g.rebalance()
	}

	result := GroupSyncResponse{Generation: g.generation, Partitions: make([]GroupPartition, 0)}
	for partition, owner := range g.owners {
		if owner == req.Member {
			result.Partitions = append(result.Partitions, GroupPartition{Partition: partition, NextOffset: g.offsets[partition]})
		}
	}
	return result, nil
}

// CommitGroup records the next offset for the live owner in this generation.
// Commit does not renew membership. Retrying the current offset is idempotent.
func (c *Controller) CommitGroup(req GroupCommitRequest) error {
	if strings.TrimSpace(req.Group) == "" || strings.TrimSpace(req.Member) == "" || strings.TrimSpace(req.Generation) == "" {
		return fmt.Errorf("%w: group, member, and generation are required", ErrInvalidGroupRequest)
	}
	if req.Partition < 0 || req.NextOffset < 0 {
		return fmt.Errorf("%w: partition and next offset must be nonnegative", ErrInvalidGroupRequest)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groups[req.Group]
	if g == nil {
		return ErrStaleGroupGeneration
	}
	if g.expire(time.Now()) {
		g.rebalance()
	}
	if _, live := g.members[req.Member]; !live || g.generation != req.Generation {
		return ErrStaleGroupGeneration
	}
	if req.Partition >= len(g.owners) || g.owners[req.Partition] != req.Member {
		return fmt.Errorf("%w: %s/%d", ErrGroupPartitionNotOwned, g.topic, req.Partition)
	}
	if req.NextOffset < g.offsets[req.Partition] {
		return fmt.Errorf("%w: %s/%d is at %d", ErrGroupOffsetRegression, g.topic, req.Partition, g.offsets[req.Partition])
	}
	g.offsets[req.Partition] = req.NextOffset
	return nil
}

func (g *consumerGroup) expire(now time.Time) bool {
	expired := false
	for member, lastSync := range g.members {
		if now.Sub(lastSync) >= GroupSessionTimeout {
			delete(g.members, member)
			expired = true
		}
	}
	return expired
}

func (g *consumerGroup) rebalance() {
	// A fresh token also distinguishes generations across controller restarts.
	g.generation = rand.Text()
	members := slices.Sorted(maps.Keys(g.members))
	if len(members) == 0 {
		clear(g.owners)
		return
	}
	for partition := range g.owners {
		g.owners[partition] = members[partition%len(members)]
	}
}
