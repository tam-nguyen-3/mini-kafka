package dashboard

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestPlaygroundFaultsAndRecovery(t *testing.T) {
	ui, err := NewPlayground(t.Context(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ui.Close)

	status := func(query string) playgroundStatus {
		t.Helper()
		var result playgroundStatus
		if err := json.Unmarshal(ok(t, ui, "GET", "/api/playground"+query, nil), &result); err != nil {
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

	command("stop", leader)
	outage := await("leader measurements missing during outage", func(s playgroundSample) bool {
		return s.Fault != nil && s.Fault.Kind == "broker" && s.Rejected > 0
	})
	if outage.LeaderAvailable || outage.Waiting != nil || outage.Ready != nil || outage.Logged == nil ||
		outage.Committed == nil || outage.LeaderSeen.IsZero() {
		t.Fatalf("missing gap or stale observation during outage: %+v", outage)
	}
	command("restart", leader)
	await("writes resume from saved log", func(s playgroundSample) bool {
		return s.Fault == nil && s.LeaderAvailable && s.Acknowledged > outage.Acknowledged &&
			s.Logged != nil && *s.Logged > *outage.Logged
	})
	command("pause", 0)
	drained := await("both backlogs drain", func(s playgroundSample) bool {
		return s.Event != "Producer paused" && s.Waiting != nil && s.Ready != nil && *s.Waiting == 0 && *s.Ready == 0
	})
	if drained.Logged == nil || drained.Consumed != drained.Acknowledged || drained.Consumed != *drained.Logged ||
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
}
