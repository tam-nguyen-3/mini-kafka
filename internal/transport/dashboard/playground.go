package dashboard

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/client"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

const (
	playgroundTopic    = "playground"
	playgroundBrokers  = 3
	playgroundInterval = 200 * time.Millisecond
	playgroundHistory  = 3000 // about ten minutes of regular samples
	playgroundStopped  = "broker is stopped"
)

type localController struct{ *controller.Controller }

func (c localController) Metadata(ctx context.Context) (broker.ClusterMetadata, error) {
	if err := ctx.Err(); err != nil {
		return broker.ClusterMetadata{}, err
	}
	return c.Controller.Metadata(), nil
}

func (c localController) SyncLeadership(ctx context.Context, req broker.LeadershipRequest) (broker.LeadershipState, error) {
	if err := ctx.Err(); err != nil {
		return broker.LeadershipState{}, err
	}
	return c.Controller.SyncLeadership(req)
}

// The listener preserves the advertised address across broker restarts. Only
// the running broker instance serves requests and participates in replication.
type playgroundNode struct {
	mu          sync.RWMutex
	id          broker.BrokerID
	addr        string
	server      *http.Server
	handler     http.Handler
	core        *broker.Broker
	cancel      context.CancelFunc
	done        chan struct{}
	cutFollower string
}

func (n *playgroundNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Host != n.addr {
		http.Error(w, "invalid broker host", http.StatusForbidden)
		return
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.handler == nil || (n.cutFollower != "" && r.URL.Path == "/replica-fetch" && r.URL.Query().Get("followerId") == n.cutFollower) {
		// net/http closes the connection without sending a broker response.
		panic(http.ErrAbortHandler)
	}
	n.handler.ServeHTTP(w, r)
}

type playgroundFault struct {
	Kind   string          `json:"kind"`
	Target broker.BrokerID `json:"target"`
	Source broker.BrokerID `json:"-"` // the leader whose replication path was cut
}

type playgroundCommand struct {
	Action string          `json:"action"`
	Target broker.BrokerID `json:"target"`
}

type playgroundSample struct {
	Sequence        uint64           `json:"sequence"`
	Elapsed         int64            `json:"elapsedMs"`
	Produced        int64            `json:"produced"`
	Acknowledged    int64            `json:"acknowledged"`
	Rejected        int64            `json:"rejected"`
	Unknown         int64            `json:"unknown"`
	Logged          *int64           `json:"logged"`
	Committed       *int64           `json:"committed"`
	Consumed        int64            `json:"consumed"`
	Waiting         *int64           `json:"waiting"`
	Ready           *int64           `json:"ready"`
	LeaderSeen      time.Time        `json:"leaderSeen"`
	ObservedLeader  broker.BrokerID  `json:"observedLeader"`
	LeaderAvailable bool             `json:"leaderAvailable"`
	Event           string           `json:"event,omitempty"`
	Fault           *playgroundFault `json:"fault"`
}

type playground struct {
	ctx        context.Context
	cancel     context.CancelFunc
	worker     sync.WaitGroup
	start      time.Time
	id         string
	dir        string
	controller localController
	brokers    *transport.HTTPBrokerClient
	nodes      map[broker.BrokerID]*playgroundNode
	tp         broker.TopicPartition
	producer   *client.Producer
	consumer   *client.Consumer

	mu                                                  sync.Mutex
	closed                                              bool
	active                                              bool
	producing                                           bool
	recovering                                          bool
	fault                                               *playgroundFault
	produced, acknowledged, rejected, unknown, consumed int64
	sendError                                           string
	consumeError                                        string
	lastLeader                                          broker.PartitionState
	observedLeader                                      broker.BrokerID
	leaderSeen                                          time.Time
	sequence                                            uint64
	samples                                             []playgroundSample
	replication                                         replicationStatus
	nextEvent                                           uint64
}

// NewPlayground creates a dedicated cluster behind the regular dashboard.
// Each broker uses temporary disk storage so a restart can recover its log.
func NewPlayground(parent context.Context, timeout time.Duration) (*Server, error) {
	bc, err := transport.NewHTTPBrokerClient(timeout)
	if err != nil {
		return nil, err
	}
	ctl, err := controller.New(bc)
	if err != nil {
		return nil, err
	}
	ctl.LeaderElection = true
	dir, err := os.MkdirTemp("", "minikafka-playground-")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	p := &playground{
		ctx: ctx, cancel: cancel, start: time.Now(), id: rand.Text(), dir: dir,
		controller: localController{ctl}, brokers: bc,
		nodes: make(map[broker.BrokerID]*playgroundNode),
		tp:    broker.TopicPartition{Topic: playgroundTopic},
	}
	ready := false
	defer func() {
		if !ready {
			_ = p.close()
		}
	}()
	for id := broker.BrokerID(1); id <= playgroundBrokers; id++ {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		n := &playgroundNode{id: id, addr: listener.Addr().String()}
		n.server = &http.Server{Handler: n, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, IdleTimeout: 10 * time.Second}
		p.nodes[id] = n
		p.worker.Go(func() { _ = n.server.Serve(listener) })
		if err := p.startNode(n); err != nil {
			return nil, err
		}
	}
	if err := ctl.CreateTopic(ctx, p.tp.Topic, 1, playgroundBrokers); err != nil {
		return nil, err
	}
	p.producer, err = client.NewProducer(p.controller, bc)
	if err != nil {
		return nil, err
	}
	p.consumer, err = client.NewConsumer(p.controller, bc)
	if err != nil {
		return nil, err
	}
	if err := p.consumer.Assign(ctx, p.tp); err != nil {
		return nil, err
	}
	ui, err := New(p.controller, bc, timeout)
	if err != nil {
		return nil, err
	}
	ui.playground = p
	p.observeReplication()
	p.sample("")
	p.worker.Go(p.run)
	ready = true
	return ui, nil
}

func (p *playground) startNode(n *playgroundNode) error {
	b, err := broker.NewPersistentWithClock(n.id, p.dir, time.Now)
	if err != nil {
		return err
	}
	if err := b.RestoreMetadata(p.controller.Controller.Metadata()); err != nil {
		return errors.Join(err, b.Close())
	}
	session, err := p.controller.RegisterBrokerSession(n.id, n.addr)
	if err != nil {
		return errors.Join(err, b.Close())
	}
	b.ConfigureLeadership(p.controller, session)
	ctx, cancel := context.WithCancel(p.ctx)
	done := make(chan struct{})
	n.mu.Lock()
	n.core, n.handler, n.cancel, n.done = b, transport.NewBrokerServer(b), cancel, done
	n.mu.Unlock()
	go func() {
		defer close(done)
		logger := slog.New(slog.DiscardHandler)
		var workers sync.WaitGroup
		workers.Go(func() { b.RunLeadership(ctx, p.brokers, logger) })
		workers.Go(func() { b.RunCheckpoints(ctx, logger) })
		workers.Go(func() {
			controller.RunHeartbeats(ctx, func(ctx context.Context) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return p.controller.Heartbeat(n.id, session)
			}, logger)
		})
		workers.Wait()
	}()
	return nil
}

func (n *playgroundNode) stop() error {
	n.mu.Lock()
	n.handler = nil
	n.mu.Unlock()
	if n.core == nil {
		return nil
	}
	n.cancel()
	<-n.done
	b := n.core
	n.core = nil
	return b.Close()
}

func (p *playground) close() error {
	p.cancel()
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	var err error
	for _, n := range p.nodes {
		err = errors.Join(err, n.server.Close(), n.stop())
	}
	p.worker.Wait()
	return errors.Join(err, os.RemoveAll(p.dir))
}

func (p *playground) run() {
	ticker := time.NewTicker(playgroundInterval)
	defer ticker.Stop()
	ticks := 0
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.mu.Lock()
			if !p.closed && p.ctx.Err() == nil {
				ticks++
				if p.active && ticks%3 == 0 {
					p.poll()
				}
				p.observeReplication()
				if p.active {
					p.sample("")
				}
				if p.producing {
					for range 2 {
						p.send()
					}
				}
			}
			p.mu.Unlock()
		}
	}
}

func (p *playground) send() {
	p.produced++
	_, _, err := p.producer.Send(p.ctx, p.tp.Topic, "", fmt.Sprintf("playground record %d", p.produced))
	switch {
	case err == nil:
		p.acknowledged++
		p.sendError = ""
	case errors.Is(err, broker.ErrNotLeader):
		p.rejected++
		p.sendError = err.Error()
	default:
		p.unknown++
		p.sendError = err.Error()
	}
}

func (p *playground) poll() {
	result, err := p.consumer.Poll(p.ctx, 12)
	p.consumed += int64(len(result.Records))
	if err == nil && len(result.PartitionErrors) != 0 {
		err = result.PartitionErrors[0]
	}
	p.consumeError = ""
	if err != nil {
		p.consumeError = err.Error()
	}
}

// The producer, consumer and sampler are serialized by p.mu. LEO and HW
// come from the same observation of the currently serving leader.
func (p *playground) sample(event string) {
	leader := p.replication.servingLeader()
	if leader != nil {
		p.lastLeader, p.leaderSeen = *leader.Log, leader.ObservedAt
		p.observedLeader = leader.ID
	}
	p.sequence++
	s := playgroundSample{
		Sequence: p.sequence, Elapsed: time.Since(p.start).Milliseconds(),
		Produced: p.produced, Acknowledged: p.acknowledged, Rejected: p.rejected, Unknown: p.unknown,
		Committed: p.lastLeader.HighWatermark, Consumed: p.consumed,
		LeaderSeen: p.leaderSeen, ObservedLeader: p.observedLeader, LeaderAvailable: leader != nil, Event: event, Fault: p.fault,
	}
	if !p.leaderSeen.IsZero() {
		s.Logged = new(p.lastLeader.LogEndOffset)
	}
	if leader != nil {
		s.Waiting = new(*s.Logged - *s.Committed)
		if p.consumed <= *s.Committed {
			s.Ready = new(*s.Committed - p.consumed)
		}
	}
	if s.Event == "" && p.recovering && s.Waiting != nil && s.Ready != nil && *s.Waiting == 0 && *s.Ready == 0 {
		s.Event = "Backlogs drained"
		p.recovering = false
	}
	if len(p.samples) >= playgroundHistory {
		p.samples = p.samples[1:]
	}
	p.samples = append(p.samples, s)
}

func (p *playground) command(w http.ResponseWriter, r *http.Request) {
	var cmd playgroundCommand
	if err := decode(w, r, &cmd); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := r.Context().Err(); err != nil {
		fail(w, http.StatusRequestTimeout, err)
		return
	}
	if p.closed || p.ctx.Err() != nil {
		fail(w, http.StatusServiceUnavailable, fmt.Errorf("playground is shutting down"))
		return
	}
	var event string
	switch cmd.Action {
	case "start":
		if !p.producing {
			event = "Producer resumed"
			if !p.active {
				p.start = time.Now()
				p.samples = nil
				event = "Traffic started"
			}
			p.active, p.producing = true, true
		}
	case "pause":
		if p.producing {
			p.producing = false
			event = "Producer paused"
		}
	case "cut", "stop":
		if p.fault != nil {
			fail(w, http.StatusConflict, fmt.Errorf("clear the active fault before applying another"))
			return
		}
		if cmd.Action == "cut" && !p.active {
			fail(w, http.StatusConflict, fmt.Errorf("start traffic before cutting a replication link"))
			return
		}
		p.observeReplication()
		placement := p.replication.Placement
		node := p.nodes[cmd.Target]
		if node == nil || cmd.Action == "cut" && (cmd.Target == placement.Leader || !slices.Contains(placement.Replicas, cmd.Target)) {
			fail(w, http.StatusBadRequest, fmt.Errorf("invalid fault target"))
			return
		}
		p.recovering = false
		if cmd.Action == "cut" {
			leader := p.nodes[placement.Leader]
			leader.mu.Lock()
			leader.cutFollower = strconv.Itoa(int(cmd.Target))
			leader.mu.Unlock()
			p.fault = &playgroundFault{Kind: "link", Target: cmd.Target, Source: leader.id}
			event = fmt.Sprintf("Link cut · Broker %d", cmd.Target)
		} else {
			p.fault = &playgroundFault{Kind: "broker", Target: cmd.Target}
			event = fmt.Sprintf("Broker %d stopped", cmd.Target)
			err := node.stop()
			p.addReplicationEvent("stopped", cmd.Target, 0, placement.Epoch, time.Now())
			if err != nil {
				p.observeReplication()
				p.sample(event)
				fail(w, http.StatusInternalServerError, err)
				return
			}
		}
	case "heal", "restart":
		if p.fault == nil || p.fault.Target != cmd.Target ||
			cmd.Action == "heal" && p.fault.Kind != "link" ||
			cmd.Action == "restart" && p.fault.Kind != "broker" {
			fail(w, http.StatusConflict, fmt.Errorf("the requested fault is no longer active"))
			return
		}
		if cmd.Action == "heal" {
			leader := p.nodes[p.fault.Source]
			leader.mu.Lock()
			leader.cutFollower = ""
			leader.mu.Unlock()
			event = fmt.Sprintf("Link healed · Broker %d", cmd.Target)
		} else {
			if err := p.startNode(p.nodes[cmd.Target]); err != nil {
				fail(w, http.StatusInternalServerError, err)
				return
			}
			event = fmt.Sprintf("Broker %d restarted", cmd.Target)
			p.addReplicationEvent("restarted", cmd.Target, 0, p.replication.Placement.Epoch, time.Now())
		}
		p.fault = nil
		p.recovering = true
	default:
		fail(w, http.StatusBadRequest, fmt.Errorf("unknown playground action"))
		return
	}
	if event != "" {
		p.observeReplication()
		p.sample(event)
	}
	respond(w, http.StatusOK, struct{}{})
}

type playgroundStatus struct {
	ID            string                `json:"id"`
	Topic         broker.TopicPartition `json:"topic"`
	Leader        broker.BrokerID       `json:"leader"`
	Replicas      []broker.BrokerID     `json:"replicas"`
	Active        bool                  `json:"active"`
	Producing     bool                  `json:"producing"`
	Fault         *playgroundFault      `json:"fault"`
	SendError     string                `json:"sendError"`
	ConsumeError  string                `json:"consumeError"`
	FirstSequence uint64                `json:"firstSequence"`
	Samples       []playgroundSample    `json:"samples"`
}

func (p *playground) status(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	if r.URL.Query().Get("run") != p.id {
		after = 0
	}
	p.mu.Lock()
	i := sort.Search(len(p.samples), func(i int) bool { return p.samples[i].Sequence > after })
	status := playgroundStatus{
		ID: p.id, Topic: p.tp, Leader: p.replication.Placement.Leader, Replicas: p.replication.Placement.Replicas,
		Active: p.active, Producing: p.producing, Fault: p.fault,
		SendError: p.sendError, ConsumeError: p.consumeError,
		FirstSequence: p.samples[0].Sequence, Samples: slices.Clone(p.samples[i:]),
	}
	p.mu.Unlock()
	respond(w, http.StatusOK, status)
}
