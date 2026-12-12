package dashboard

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPlaygroundFaultsAndRecovery(t *testing.T) {
	ui, err := NewPlayground(t.Context(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ui.Close)
	if page := string(ok(t, ui, "GET", "/replication", nil)); !strings.Contains(page, "Follower inspector") {
		t.Fatal("replication page did not render")
	}

	status := func(query string) playgroundStatus {
		t.Helper()
		var result playgroundStatus
		if err := json.Unmarshal(ok(t, ui, "GET", "/api/playground"+query, nil), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	replication := func() replicationStatus {
		t.Helper()
		var result replicationStatus
		if err := json.Unmarshal(ok(t, ui, "GET", "/api/replication", nil), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	initial := status("")
	command := func(action string, target int) {
		t.Helper()
		ok(t, ui, "POST", "/api/playground", map[string]any{"action": action, "target": target})
	}
	await := func(label string, check func(playgroundSample) bool) playgroundSample {
		t.Helper()
		deadline := time.Now().Add(6 * time.Second)
		for {
			result := status("")
			last := result.Samples[len(result.Samples)-1]
			if check(last) {
				return last
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: last sample = %+v, send error = %q, consume error = %q", label, last, result.SendError, result.ConsumeError)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	command("start", 0)
	base := await("healthy progress", func(s playgroundSample) bool {
		return s.Consumed > 0 && s.Committed != nil && *s.Committed >= s.Consumed
	})
	result := status(fmt.Sprintf("?run=%s&after=%d", initial.ID, initial.Samples[0].Sequence))
	if len(result.Samples) == 0 || result.Samples[0].Event != "Traffic started" {
		t.Fatalf("missing start event in update: %+v", result.Samples)
	}

	leader := int(initial.Leader)
	follower := int(initial.Replicas[1])
	command("cut", follower)
	if code, _ := call(t, ui, "POST", "/api/playground", playgroundCommand{"stop", initial.Leader}); code != http.StatusConflict {
		t.Fatalf("overlapping fault status = %d", code)
	}
	stalled := await("replication stalls while writes succeed", func(s playgroundSample) bool {
		return s.Waiting != nil && *s.Waiting >= 8 && s.Ready != nil && *s.Ready == 0 && s.Acknowledged > base.Acknowledged
	})
	command("heal", follower)
	await("replication catches up under load", func(s playgroundSample) bool {
		return s.Fault == nil && s.Committed != nil && *s.Committed > *stalled.Logged && s.Produced > stalled.Produced
	})
	before, err := ui.playground.brokers.Fetch(t.Context(), replication().Brokers[leader-1].BrokerInfo, initial.Topic, 0, 10)
	if err != nil || len(before.Records) == 0 {
		t.Fatalf("read committed prefix: %v, %+v", err, before)
	}

	command("stop", leader)
	firstStop := replication()
	if firstStop.Brokers[leader-1].Running || firstStop.Placement.Leader != initial.Leader {
		t.Fatalf("stop should be visible before election: %+v", firstStop)
	}
	outage := await("leader measurements missing during outage", func(s playgroundSample) bool {
		return s.Fault != nil && s.Fault.Kind == "broker" && s.Unknown > 0
	})
	if outage.LeaderAvailable || outage.Waiting != nil || outage.Ready != nil || outage.Logged == nil ||
		outage.Committed == nil || outage.LeaderSeen.IsZero() {
		t.Fatalf("missing gap or stale observation during outage: %+v", outage)
	}
	takeover := await("replacement leader serving while original is stopped", func(s playgroundSample) bool {
		return s.Fault != nil && s.LeaderAvailable && s.ObservedLeader != initial.Leader &&
			s.Acknowledged > outage.Acknowledged
	})
	after := replication()
	if after.Placement.Epoch != firstStop.Placement.Epoch+1 || after.Placement.Leader != takeover.ObservedLeader ||
		after.Placement.Unavailable || after.Brokers[leader-1].Online || status("").Leader != after.Placement.Leader {
		t.Fatalf("inconsistent takeover across views: %+v", after)
	}
	if len(after.Events) != 3 || after.Events[0].Kind != "stopped" || after.Events[1].Kind != "offline" ||
		after.Events[2].Kind != "elected" || after.Events[2].PreviousLeader != initial.Leader ||
		after.Events[2].Broker != after.Placement.Leader || after.Events[2].Epoch != after.Placement.Epoch {
		t.Fatalf("expected stop, offline and election events: %+v", after.Events)
	}
	read, err := ui.playground.brokers.Fetch(t.Context(), after.Brokers[int(after.Placement.Leader)-1].BrokerInfo, initial.Topic, 0, len(before.Records))
	if err != nil || !slices.Equal(read.Records, before.Records) {
		t.Fatalf("committed prefix did not survive takeover: %v, %+v", err, read)
	}
	command("restart", leader)
	command("pause", 0)
	drained := await("both backlogs drain", func(s playgroundSample) bool {
		n := replication().Brokers[leader-1]
		return n.Online && n.Log != nil && n.Log.Epoch == after.Placement.Epoch && n.InSync != nil && *n.InSync &&
			n.Lag != nil && *n.Lag == 0 && s.Waiting != nil && s.Ready != nil && *s.Waiting == 0 && *s.Ready == 0
	})
	if drained.ObservedLeader != after.Placement.Leader || drained.Logged == nil || drained.Consumed != *drained.Logged ||
		drained.Acknowledged+drained.Rejected+drained.Unknown != drained.Produced {
		t.Fatalf("record totals did not reconcile: %+v", drained)
	}

	events := map[string]bool{}
	for _, s := range status("").Samples {
		events[s.Event] = true
	}
	for _, event := range []string{
		fmt.Sprintf("Link cut · Broker %d", follower), fmt.Sprintf("Link healed · Broker %d", follower),
		fmt.Sprintf("Broker %d stopped", leader), fmt.Sprintf("Broker %d restarted", leader),
		"Backlogs drained",
	} {
		if !events[event] {
			t.Errorf("missing historical event %q", event)
		}
	}
}

func TestConnectedDashboardHasNoPlaygroundControls(t *testing.T) {
	f := setup(t)
	for _, method := range []string{"GET", "POST"} {
		if code, _ := call(t, f.ui, method, "/api/playground", playgroundCommand{"stop", 1}); code != http.StatusNotFound {
			t.Errorf("%s playground endpoint on connected dashboard returned %d", method, code)
		}
	}
	for _, path := range []string{"/replication", "/api/replication"} {
		if code, _ := call(t, f.ui, "GET", path, nil); code != http.StatusNotFound {
			t.Errorf("%s on connected dashboard returned %d", path, code)
		}
	}
}
