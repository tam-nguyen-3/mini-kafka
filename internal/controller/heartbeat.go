package controller

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
)

const BrokerHeartbeatTimeout = 5 * time.Second

// ErrStaleBrokerSession indicates that a heartbeat has no matching current registration.
var ErrStaleBrokerSession = errors.New("unknown or stale broker session")

// BrokerStatus describes a registered broker's heartbeat status.
type BrokerStatus struct {
	broker.BrokerInfo
	Online bool `json:"online"`
}

type brokerRegistration struct {
	info          broker.BrokerInfo
	session       string
	lastHeartbeat time.Time
}

func (b brokerRegistration) online(now time.Time) bool {
	return now.Sub(b.lastHeartbeat) < BrokerHeartbeatTimeout
}

// RegisterBrokerSession starts a new session. An existing broker ID retains its address.
func (c *Controller) RegisterBrokerSession(id broker.BrokerID, addr string) (string, error) {
	if strings.TrimSpace(addr) == "" {
		return "", ErrInvalidBrokerAddress
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.brokers[id]; ok && existing.info.Addr != addr {
		return "", fmt.Errorf("%w: %d", ErrBrokerConflict, id)
	}
	session := rand.Text()
	c.brokers[id] = brokerRegistration{
		info:          broker.BrokerInfo{ID: id, Addr: addr},
		session:       session,
		lastHeartbeat: time.Now(),
	}
	return session, nil
}

// Heartbeat updates liveness for the current session, including after a timeout.
func (c *Controller) Heartbeat(id broker.BrokerID, session string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.brokers[id]
	if !ok || b.session != session {
		return fmt.Errorf("%w: broker %d", ErrStaleBrokerSession, id)
	}
	b.lastHeartbeat = time.Now()
	c.brokers[id] = b
	return nil
}

// BrokerStatuses evaluates registered brokers' deadlines and returns a fresh snapshot.
func (c *Controller) BrokerStatuses() []BrokerStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.brokerStatusesLocked(time.Now())
}

func (c *Controller) brokerStatusesLocked(now time.Time) []BrokerStatus {
	statuses := make([]BrokerStatus, 0, len(c.brokers))
	for _, b := range c.sortedBrokers() {
		statuses = append(statuses, BrokerStatus{BrokerInfo: b, Online: c.brokers[b.ID].online(now)})
	}
	return statuses
}

// RunHeartbeats reports one broker session until its lifecycle ends.
func RunHeartbeats(ctx context.Context, send func(context.Context) error, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := send(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("broker heartbeat failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
