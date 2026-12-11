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
	"github.com/tam-nguyen-3/mini-kafka/internal/protocol"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

const (
	playgroundTopic    = "playground"
	playgroundBrokers  = 3
	playgroundInterval = 200 * time.Millisecond
	playgroundHistory  = 3000 // about ten minutes of regular samples
)

type localController struct{ *controller.Controller }

func (c localController) Metadata(ctx context.Context) (broker.ClusterMetadata, error) {
	if err := ctx.Err(); err != nil {
		return broker.ClusterMetadata{}, err
	}
	return c.Controller.Metadata(), nil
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
	if n.handler == nil {
		respond(w, http.StatusServiceUnavailable, protocol.ErrorResponse{Code: protocol.CodeUnavailable, Message: "broker is stopped"})
		return
	}
	if n.cutFollower != "" && r.URL.Path == "/replica-fetch" && r.URL.Query().Get("followerId") == n.cutFollower {
		// net/http closes the connection without sending a broker response.
		panic(http.ErrAbortHandler)
	}
	n.handler.ServeHTTP(w, r)
}

type playgroundFault struct {
	Kind   string          `json:"kind"`
	Target broker.BrokerID `json:"target"`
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
	leader     broker.BrokerInfo
	replicas   []broker.BrokerID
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
	leaderSeen                                          time.Time
	sequence                                            uint64
	samples                                             []playgroundSample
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
		if err := ctl.RegisterBroker(id, n.addr); err != nil {
			return nil, err
		}
		if err := p.startNode(n); err != nil {
			return nil, err
		}
	}
	if err := ctl.CreateTopic(ctx, p.tp.Topic, 1, playgroundBrokers); err != nil {
		return nil, err
	}
	meta := ctl.Metadata()
	p.replicas = meta.Partitions[0].Replicas
	for _, b := range meta.Brokers {
		if b.ID == meta.Partitions[0].Leader {
			p.leader = b
			break
		}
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
	ctx, cancel := context.WithCancel(p.ctx)
	done := make(chan struct{})
	n.mu.Lock()
	n.core, n.handler, n.cancel, n.done = b, transport.NewBrokerServer(b), cancel, done
	n.mu.Unlock()
	go func() {
		defer close(done)
		b.RunReplication(ctx, p.controller, p.brokers, slog.New(slog.DiscardHandler))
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
			if p.active && !p.closed && p.ctx.Err() == nil {
				ticks++
				if ticks%3 == 0 {
					p.poll()
				}
				p.sample("")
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
	case p.fault != nil && p.fault.Kind == "broker" && p.fault.Target == p.leader.ID:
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
// come from the same broker observation. A restarted leader may temporarily
// expose a watermark below the retained consumer position.
func (p *playground) sample(event string) {
	available := false
	states, err := p.brokers.State(p.ctx, p.leader)
	if err == nil {
		for _, state := range states {
			if state.TopicPartition == p.tp && state.HighWatermark != nil {
				p.lastLeader, p.leaderSeen = state, time.Now()
				available = true
				break
			}
		}
	}
	p.sequence++
	s := playgroundSample{
		Sequence: p.sequence, Elapsed: time.Since(p.start).Milliseconds(),
		Produced: p.produced, Acknowledged: p.acknowledged, Rejected: p.rejected, Unknown: p.unknown,
		Committed: p.lastLeader.HighWatermark, Consumed: p.consumed,
		LeaderSeen: p.leaderSeen, LeaderAvailable: available, Event: event, Fault: p.fault,
	}
	if !p.leaderSeen.IsZero() {
		s.Logged = new(p.lastLeader.LogEndOffset)
	}
	if available {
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
		if !p.active || p.fault != nil {
			fail(w, http.StatusConflict, fmt.Errorf("start traffic and clear any active fault before applying another"))
			return
		}
		node := p.nodes[cmd.Target]
		if node == nil || cmd.Action == "cut" && (cmd.Target == p.leader.ID || !slices.Contains(p.replicas, cmd.Target)) {
			fail(w, http.StatusBadRequest, fmt.Errorf("invalid fault target"))
			return
		}
		p.recovering = false
		if cmd.Action == "cut" {
			leader := p.nodes[p.leader.ID]
			leader.mu.Lock()
			leader.cutFollower = strconv.Itoa(int(cmd.Target))
			leader.mu.Unlock()
			p.fault = &playgroundFault{"link", cmd.Target}
			event = fmt.Sprintf("Link cut · Broker %d", cmd.Target)
		} else {
			p.fault = &playgroundFault{"broker", cmd.Target}
			event = fmt.Sprintf("Broker %d stopped", cmd.Target)
			if err := node.stop(); err != nil {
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
			leader := p.nodes[p.leader.ID]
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
		}
		p.fault = nil
		p.recovering = true
	default:
		fail(w, http.StatusBadRequest, fmt.Errorf("unknown playground action"))
		return
	}
	if event != "" {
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
		ID: p.id, Topic: p.tp, Leader: p.leader.ID, Replicas: p.replicas,
		Active: p.active, Producing: p.producing, Fault: p.fault,
		SendError: p.sendError, ConsumeError: p.consumeError,
		FirstSequence: p.samples[0].Sequence, Samples: slices.Clone(p.samples[i:]),
	}
	p.mu.Unlock()
	respond(w, http.StatusOK, status)
}
