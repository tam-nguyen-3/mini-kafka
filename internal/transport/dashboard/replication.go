package dashboard

import (
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
)

const replicationEventLimit = 128

type replicationEvent struct {
	Sequence       uint64          `json:"sequence"`
	At             time.Time       `json:"at"`
	Kind           string          `json:"kind"`
	Broker         broker.BrokerID `json:"broker"`
	PreviousLeader broker.BrokerID `json:"previousLeader,omitempty"`
	Epoch          uint64          `json:"epoch"`
}

type replicaObservation struct {
	controller.BrokerStatus
	Running    bool                   `json:"running"`
	ObservedAt time.Time              `json:"observedAt"`
	Error      string                 `json:"error,omitempty"`
	Log        *broker.PartitionState `json:"log"`
	Lag        *int64                 `json:"lag"`
	InSync     *bool                  `json:"inSync"`
}

type replicationStatus struct {
	Placement    broker.PartitionMetadata `json:"placement"`
	ControllerAt time.Time                `json:"controllerAt"`
	Brokers      []replicaObservation     `json:"brokers"`
	Events       []replicationEvent       `json:"events"`
	Fault        *playgroundFault         `json:"fault"`
	Active       bool                     `json:"active"`
	Producing    bool                     `json:"producing"`
}

// servingLeader ties broker progress to the controller's placement and epoch.
// A promoted broker may still be applying that epoch or awaiting its lease.
func (s *replicationStatus) servingLeader() *replicaObservation {
	if s.Placement.Unavailable {
		return nil
	}
	for i := range s.Brokers {
		n := &s.Brokers[i]
		if n.ID == s.Placement.Leader && n.Error == "" && n.Log != nil &&
			n.Log.Epoch == s.Placement.Epoch && n.Log.Serving && n.Log.HighWatermark != nil {
			return n
		}
	}
	return nil
}

func (p *playground) addReplicationEvent(kind string, id, previous broker.BrokerID, epoch uint64, at time.Time) {
	p.nextEvent++
	p.replication.Events = append(p.replication.Events, replicationEvent{p.nextEvent, at, kind, id, previous, epoch})
	if len(p.replication.Events) > replicationEventLimit {
		p.replication.Events = p.replication.Events[1:]
	}
}

// observeReplication runs with p.mu held after startup. Controller placement
// and liveness come from one read. Broker reads have their own observation times.
func (p *playground) observeReplication() {
	metadata, statuses := p.controller.Observe()
	at := time.Now()
	var placement broker.PartitionMetadata
	for _, part := range metadata.Partitions {
		if part.TopicPartition == p.tp {
			placement = part
			break
		}
	}
	previous := p.replication
	prior := make(map[broker.BrokerID]replicaObservation, len(previous.Brokers))
	for _, n := range previous.Brokers {
		prior[n.ID] = n
	}
	next := make([]replicaObservation, len(statuses))
	var reads sync.WaitGroup
	for i, status := range statuses {
		n := prior[status.ID]
		if n.Online && !status.Online {
			p.addReplicationEvent("offline", status.ID, 0, previous.Placement.Epoch, at)
		}
		n.BrokerStatus = status
		n.Running = p.nodes[status.ID].core != nil
		n.Lag, n.InSync = nil, nil
		next[i] = n
		reads.Go(func() {
			next[i] = p.observeReplica(n)
		})
	}
	if previous.Placement.Epoch != 0 && placement.Epoch > previous.Placement.Epoch {
		p.addReplicationEvent("elected", placement.Leader, previous.Placement.Leader, placement.Epoch, at)
	}
	reads.Wait()
	p.replication.Placement = placement
	p.replication.ControllerAt = at
	p.replication.Brokers = next

	leader := p.replication.servingLeader()
	if leader != nil {
		for i := range next {
			n := &next[i]
			n.InSync = new(slices.Contains(leader.Log.ISR, n.ID))
			if n.Error == "" && n.Log != nil && n.Log.Epoch == placement.Epoch && n.Log.LogEndOffset <= leader.Log.LogEndOffset {
				n.Lag = new(leader.Log.LogEndOffset - n.Log.LogEndOffset)
			}
		}
	}
}

func (p *playground) observeReplica(n replicaObservation) replicaObservation {
	if !n.Running {
		n.Error = playgroundStopped
		return n
	}
	states, err := p.brokers.State(p.ctx, n.BrokerInfo)
	if err != nil {
		n.Error = err.Error()
		return n
	}
	for _, state := range states {
		if state.TopicPartition == p.tp {
			n.Log = &state
			n.ObservedAt = time.Now()
			n.Error = ""
			return n
		}
	}
	n.Error = "partition state unavailable"
	return n
}

func (p *playground) replicationSnapshot(w http.ResponseWriter) {
	p.mu.Lock()
	status := p.replication
	status.Events = append([]replicationEvent{}, status.Events...)
	status.Fault, status.Active, status.Producing = p.fault, p.active, p.producing
	p.mu.Unlock()
	respond(w, http.StatusOK, status)
}
