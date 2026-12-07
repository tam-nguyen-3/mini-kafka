package experiment

import (
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/transport"
)

func storageProcess(t *testing.T, binary, workDir, addr, controllerAddr string, recovered int, extra ...string) *child {
	t.Helper()
	args := []string{"broker", "--id", "1", "--listen", addr, "--advertise", addr, "--controller", controllerAddr}
	args = append(args, extra...)
	c := &child{cmd: exec.Command(binary, args...), done: make(chan struct{})}
	c.cmd.Dir = workDir
	c.cmd.Env = childEnv()
	c.cmd.Stdout, c.cmd.Stderr = &c.stdout, &c.stderr
	if err := c.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { c.err = c.cmd.Wait(); close(c.done) }()
	t.Cleanup(func() {
		if err := c.stop(syscall.SIGTERM); err != nil {
			t.Errorf("stop broker: %v; stderr=%s", err, c.stderr.String())
		}
	})
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		text := c.stderr.String()
		if strings.Contains(text, "ready listen=") {
			if !strings.Contains(text, fmt.Sprintf("recovered=%d", recovered)) {
				t.Fatalf("unexpected recovery diagnostic: %s", text)
			}
			return c
		}
		select {
		case <-c.done:
			t.Fatalf("broker exited before readiness: %v; %s", c.err, c.stderr.String())
		case <-deadline.C:
			t.Fatalf("broker did not become ready: %s", c.stderr.String())
		case <-tick.C:
		}
	}
}

func TestBrokerStorageProcessRestart(t *testing.T) {
	binary := testBinary(t)
	for _, mode := range []string{"default", "custom-directory", "memory"} {
		t.Run(mode, func(t *testing.T) {
			bc, err := transport.NewHTTPBrokerClient(time.Second)
			if err != nil {
				t.Fatal(err)
			}
			core, err := controller.New(bc)
			if err != nil {
				t.Fatal(err)
			}
			ctl := httptest.NewServer(transport.NewControllerServer(core))
			defer ctl.Close()
			mc, err := transport.NewHTTPControllerClient(ctl.URL, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			slot, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := slot.Addr().String()
			if err := slot.Close(); err != nil {
				t.Fatal(err)
			}
			workDir := t.TempDir()
			var extra []string
			dataDir := filepath.Join(workDir, "data")
			if mode == "custom-directory" {
				extra = []string{"--data-dir", "custom"}
				dataDir = filepath.Join(workDir, "custom")
			} else if mode == "memory" {
				extra = []string{"--in-memory"}
			}
			first := storageProcess(t, binary, workDir, addr, ctl.URL, 0, extra...)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := mc.CreateTopic(ctx, "orders", 1, 1); err != nil {
				t.Fatal(err)
			}
			tp := broker.TopicPartition{Topic: "orders"}
			target := broker.BrokerInfo{ID: 1, Addr: addr}
			if offset, err := bc.Produce(ctx, target, tp, "key\n", "before crash"); err != nil || offset != 0 {
				t.Fatalf("initial produce: %d %v", offset, err)
			}
			before, err := bc.Fetch(ctx, target, tp, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			// This is a process crash: the OS page cache survives SIGKILL, so
			// recovery here does not establish durability across OS/power failure.
			if err := first.stop(syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			wantRecovered := 1
			if mode == "memory" {
				wantRecovered = 0
			}
			second := storageProcess(t, binary, workDir, addr, ctl.URL, wantRecovered, extra...)
			if mode == "memory" {
				if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
					t.Fatalf("memory mode created storage: %v", err)
				}
				if err := bc.AssignPartition(ctx, target, tp); err != nil {
					t.Fatal(err)
				}
			} else {
				// No reassignment: discovery restores storage under existing metadata.
				after, err := bc.Fetch(ctx, target, tp, 0, 10)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("crash recovery: before=%+v after=%+v err=%v", before, after, err)
				}
			}
			if offset, err := bc.Produce(ctx, target, tp, "", "after restart"); err != nil || offset != int64(wantRecovered) {
				t.Fatalf("continued produce: %d %v", offset, err)
			}
			if err := second.stop(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			if mode != "memory" {
				storageProcess(t, binary, workDir, addr, ctl.URL, 1, extra...)
				if state, err := bc.State(ctx, target); err != nil || len(state) != 1 || state[0].LogEndOffset != 2 {
					t.Fatalf("orderly restart: %+v %v", state, err)
				}
			}
		})
	}
}
