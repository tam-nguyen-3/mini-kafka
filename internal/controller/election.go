package controller

import (
	"encoding/hex"
	"slices"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

type replicaProof struct {
	session string
	point   broker.CommitPoint
}

type partitionLeadership struct {
	index        int
	committed    broker.CommitPoint
	proofs       map[broker.BrokerID]replicaProof
	leaseSession string
	holdUntil    time.Time
}

// SyncLeadership records replica proofs and grants authority under the
// controller lock, which also serializes promotion and commit approval.
func (c *Controller) SyncLeadership(req broker.LeadershipRequest) (broker.LeadershipState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	reg, ok := c.brokers[req.BrokerID]
	if !ok || reg.session != req.Session {
		return broker.LeadershipState{}, ErrStaleBrokerSession
	}
	s := c.elections[req.TopicPartition]
	if s == nil {
		return broker.LeadershipState{}, broker.ErrUnknownTopicOrPartition
	}
	p := &c.published[req.Topic][s.index]
	if !slices.Contains(p.Replicas, req.BrokerID) {
		return broker.LeadershipState{}, broker.ErrReplicaAssignment
	}
	now := time.Now()
	if req.Epoch == p.Epoch && reg.online(now) {
		if req.Proof != nil && *req.Proof == s.committed {
			s.proofs[req.BrokerID] = replicaProof{req.Session, *req.Proof}
		} else {
			delete(s.proofs, req.BrokerID)
		}
		if req.BrokerID == p.Leader && req.Session == s.leaseSession && now.Before(s.holdUntil) &&
			req.Proposal != nil && s.eligible(req.BrokerID, reg) && validAdvance(s.committed, *req.Proposal) &&
			c.currentReplicaSessions(*p, req.Replicas) {
			s.committed = *req.Proposal
			s.proofs[req.BrokerID] = replicaProof{req.Session, s.committed}
		}
	}

	if !now.Before(s.holdUntil) && s.leaderUnavailable(p.Leader, c.brokers[p.Leader], now) {
		for _, id := range p.Replicas {
			candidate := c.brokers[id]
			if candidate.online(now) && s.eligible(id, candidate) {
				replicas := slices.DeleteFunc(slices.Clone(p.Replicas), func(replica broker.BrokerID) bool { return replica == id })
				p.Replicas = append([]broker.BrokerID{id}, replicas...)
				p.Leader = id
				p.Epoch++
				s.leaseSession = candidate.session
				break
			}
		}
	}

	lease := req.Epoch == p.Epoch && req.BrokerID == p.Leader && reg.online(now) &&
		s.eligible(req.BrokerID, reg) && (req.Session == s.leaseSession || !now.Before(s.holdUntil))
	if lease {
		s.leaseSession = req.Session
		s.holdUntil = now.Add(broker.LeaderLeaseHold)
	}
	placement := *p
	placement.Replicas = slices.Clone(p.Replicas)
	placement.Unavailable = s.leaderUnavailable(p.Leader, c.brokers[p.Leader], now)
	return broker.LeadershipState{
		Placement: placement,
		Committed: s.committed,
		Leader:    c.brokers[p.Leader].info,
		Lease:     lease,
	}, nil
}

func (s *partitionLeadership) leaderUnavailable(id broker.BrokerID, b brokerRegistration, now time.Time) bool {
	return !b.online(now) || (s.leaseSession != "" && b.session != s.leaseSession && !s.eligible(id, b))
}

func (c *Controller) currentReplicaSessions(p broker.PartitionMetadata, replicas map[broker.BrokerID]string) bool {
	for id, session := range replicas {
		if id == p.Leader || session == "" || c.brokers[id].session != session || !slices.Contains(p.Replicas, id) {
			return false
		}
	}
	return true
}

func (s *partitionLeadership) eligible(id broker.BrokerID, b brokerRegistration) bool {
	proof, ok := s.proofs[id]
	return ok && proof.session == b.session && proof.point == s.committed
}

func validAdvance(before, after broker.CommitPoint) bool {
	if after.Offset <= before.Offset || len(after.Digest) != 64 {
		return false
	}
	_, err := hex.DecodeString(after.Digest)
	return err == nil
}
