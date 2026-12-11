package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport/dashboard"
)

func serve(ctx context.Context, command string, o options, diag *output) (result error) {
	bc, err := transport.NewHTTPBrokerClient(o.timeout)
	if err != nil {
		return err
	}
	var handler http.Handler
	var mc *transport.HTTPControllerClient
	var recovered int
	var core *broker.Broker
	logger := slog.New(slog.NewTextHandler(diag.w, nil))
	if command == "dashboard" {
		var ui *dashboard.Server
		if o.playground {
			host, _, splitErr := net.SplitHostPort(o.listen)
			if splitErr != nil || !strings.EqualFold(host, "localhost") && !net.ParseIP(host).IsLoopback() {
				return invalid("--playground requires a loopback listen address")
			}
			ui, err = dashboard.NewPlayground(ctx, o.timeout)
		} else {
			c, clientErr := transport.NewHTTPControllerClient(o.controller, o.timeout)
			if clientErr != nil {
				return usageError{clientErr}
			}
			ui, err = dashboard.New(c, bc, o.timeout)
		}
		if err != nil {
			return err
		}
		defer ui.Close()
		handler = ui
	} else if command == "controller" {
		core, err := controller.New(bc)
		if err != nil {
			return err
		}
		core.LeaderElection = o.leaderElection
		handler = transport.NewControllerServer(core)
	} else {
		o.advertise, err = transport.NormalizeAddress(o.advertise)
		if err != nil {
			return usageError{err}
		}
		mc, err = transport.NewHTTPControllerClient(o.controller, o.timeout)
		if err != nil {
			return usageError{err}
		}
		if o.inMemory {
			core, err = broker.NewWithClock(broker.BrokerID(o.id), recordClock(o.clockOffset, o.clockStep))
		} else {
			o.dataDir, err = filepath.Abs(o.dataDir)
			if err == nil {
				core, err = broker.NewPersistentWithClock(broker.BrokerID(o.id), o.dataDir, recordClock(o.clockOffset, o.clockStep))
			}
		}
		if err != nil {
			return err
		}
		core.ReplicaLagTimeout = o.replicaLagTimeout
		core.MinInSyncReplicas = o.minInSyncReplicas
		defer func() { result = errors.Join(result, core.Close()) }()
		recovered = len(core.State())
		handler = transport.NewBrokerServerWithLogger(core, logger)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", o.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	shutdown := func() error {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return errors.Join(err, server.Close())
		}
		return nil
	}
	if mc != nil {
		id := broker.BrokerID(o.id)
		session, startupErr := mc.RegisterBrokerSession(ctx, id, o.advertise)
		if startupErr != nil {
			startupErr = fmt.Errorf("register broker: %w", startupErr)
		} else {
			core.ConfigureLeadership(mc, session)
			var snapshot broker.ClusterMetadata
			snapshot, startupErr = mc.Metadata(ctx)
			if startupErr == nil {
				startupErr = core.RestoreMetadata(snapshot)
			}
			if startupErr != nil {
				startupErr = fmt.Errorf("restore broker metadata: %w", startupErr)
			}
		}
		if startupErr != nil {
			closeErr := shutdown()
			serveErr := <-done
			if errors.Is(serveErr, http.ErrServerClosed) {
				serveErr = nil
			}
			return errors.Join(startupErr, closeErr, serveErr)
		}
		workerCtx, cancelWorkers := context.WithCancel(ctx)
		var workers sync.WaitGroup
		workers.Go(func() { core.RunCheckpoints(workerCtx, logger) })
		workers.Go(func() { core.RunReplication(workerCtx, mc, bc, logger) })
		workers.Go(func() { runHeartbeats(workerCtx, mc, id, session, logger) })
		workers.Go(func() { core.RunLeadership(workerCtx, bc, logger) })
		defer func() {
			cancelWorkers()
			workers.Wait()
		}()
		if o.inMemory {
			diag.printf("broker %d ready listen=%q advertise=%q; storage=in-memory recovered=0; restart requires explicit reassignment and loses records\n", o.id, listener.Addr().String(), o.advertise)
		} else {
			diag.printf("broker %d ready listen=%q advertise=%q; storage=disk data-dir=%q recovered=%d\n", o.id, listener.Addr().String(), o.advertise, o.dataDir, recovered)
		}
	} else if o.playground {
		diag.printf("playground ready http://%s; dedicated local cluster\n", listener.Addr().String())
	} else if command == "dashboard" {
		diag.printf("dashboard ready http://%s; browser sessions are temporary; cluster=%s\n", listener.Addr().String(), o.controller)
	} else {
		diag.printf("controller ready listen=%q; registry and metadata are in memory\n", listener.Addr().String())
	}
	if diag.err != nil {
		closeErr := shutdown()
		<-done
		return errors.Join(diag.err, closeErr)
	}
	select {
	case err := <-done:
		closeErr := server.Close()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		return errors.Join(err, closeErr)
	case <-ctx.Done():
		closeErr := shutdown()
		serveErr := <-done
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		return errors.Join(closeErr, serveErr)
	}
}

func runHeartbeats(ctx context.Context, mc *transport.HTTPControllerClient, id broker.BrokerID, session string, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := mc.Heartbeat(ctx, id, session); err != nil && ctx.Err() == nil {
			logger.Warn("broker heartbeat failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Only record timestamps are simulated; all lifecycle timers use real time.
func recordClock(offset, step time.Duration) func() time.Time {
	if step == 0 {
		return func() time.Time { return time.Now().Add(offset) }
	}
	var mu sync.Mutex
	next := time.Now().Add(offset)
	return func() time.Time { mu.Lock(); defer mu.Unlock(); value := next; next = next.Add(step); return value }
}
