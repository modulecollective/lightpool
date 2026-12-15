package experiment

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modulecollective/lightpool/core"
	"github.com/modulecollective/lightpool/sim"
	"github.com/modulecollective/lightpool/sim/trace"
	"github.com/modulecollective/lightpool/wire"
)

func TestStallCasesDelayEveryAnomalyLinkInThePauseWindows(t *testing.T) {
	for _, c := range []struct {
		name, pauses string
		delay        time.Duration
		windows      int
	}{
		{"stall-600ms", "threshold", 600 * time.Millisecond, 1},
		{"stall-2400ms", "threshold", 2400 * time.Millisecond, 1},
		{"stall-interval-600ms", "interval", 600 * time.Millisecond, 35},
		{"stall-interval-2400ms", "interval", 2400 * time.Millisecond, 35},
	} {
		for replicate := uint64(1); replicate <= 10; replicate++ {
			spec, scenario, err := Fixture(c.name, replicate, "source")
			if err != nil {
				t.Fatal(err)
			}
			if err = validateSpec(spec, scenario); err != nil {
				t.Fatal(c.name, err)
			}
			pauseSpec, paused, err := Fixture(c.pauses, replicate, "source")
			if err != nil {
				t.Fatal(err)
			}
			_, healthy, err := Fixture("healthy", replicate, "source")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(spec.Anomaly, pauseSpec.Anomaly) || len(spec.Anomaly) != 4 || len(spec.HealthyPairs) != 0 || spec.Target != "" {
				t.Fatal(c.name, "anomaly set differs from", c.pauses, spec.Anomaly, pauseSpec.Anomaly)
			}
			if !slices.EqualFunc(scenario.Actions, healthy.Actions, func(a, b sim.Action) bool { return HashJSON(a) == HashJSON(b) }) {
				t.Fatal(c.name, "actions differ from healthy: a stall case must not pause, crash or update")
			}
			// Each pause window becomes one block of 236 Delay faults with the
			// same bounds: one entry per directed link touching the anomaly set.
			var bounds [][2]core.Instant
			for _, a := range paused.Actions {
				if a.Kind == "pause" && a.Node == pauseSpec.Anomaly[0] {
					bounds = append(bounds, [2]core.Instant{a.At, a.At.Add(a.Duration)})
				}
			}
			if len(bounds) != c.windows || len(scenario.Faults) != 236*c.windows {
				t.Fatal(c.name, "windows or fault count", len(bounds), len(scenario.Faults))
			}
			for w, window := range bounds {
				seen := map[[2]string]bool{}
				for _, f := range scenario.Faults[236*w : 236*(w+1)] {
					link := [2]string{f.From, f.To}
					if f.Start != window[0] || f.End != window[1] || seen[link] || f.From == f.To || !slices.Contains(spec.Anomaly, f.From) && !slices.Contains(spec.Anomaly, f.To) {
						t.Fatal(c.name, "fault outside its window, repeated or on an unimpaired link", f)
					}
					seen[link] = true
					if f != (sim.Fault{From: f.From, To: f.To, Start: f.Start, End: f.End, Delay: c.delay}) {
						t.Fatal(c.name, "fault sets more than Delay", f)
					}
				}
				for _, a := range scenario.Nodes {
					for _, b := range scenario.Nodes {
						x, y := a.Identity.Name, b.Identity.Name
						if want := x != y && (slices.Contains(spec.Anomaly, x) || slices.Contains(spec.Anomaly, y)); want != seen[[2]string{x, y}] {
							t.Fatal(c.name, "link coverage", x, y, want)
						}
					}
				}
			}
			// Apart from its faults the scenario is the healthy one, and apart
			// from its name the spec is the pause case's.
			scenario.Faults = nil
			spec.Case = pauseSpec.Case
			if HashJSON(scenario) != HashJSON(healthy) || HashJSON(spec) != HashJSON(pauseSpec) {
				t.Fatal(c.name, "differs outside its faults and case name")
			}
		}
	}
}

func TestStallHealthyIsTheHealthyScenarioWithTheAnomalySetNamed(t *testing.T) {
	for replicate := uint64(1); replicate <= 10; replicate++ {
		spec, scenario, err := Fixture("stall-healthy", replicate, "source")
		if err != nil {
			t.Fatal(err)
		}
		if err = validateSpec(spec, scenario); err != nil {
			t.Fatal(err)
		}
		healthySpec, healthy, err := Fixture("healthy", replicate, "source")
		if err != nil {
			t.Fatal(err)
		}
		thresholdSpec, _, err := Fixture("threshold", replicate, "source")
		if err != nil {
			t.Fatal(err)
		}
		if len(scenario.Faults) != 0 || HashJSON(scenario) != HashJSON(healthy) {
			t.Fatal("stall-healthy scenario differs from healthy")
		}
		if !slices.Equal(spec.Anomaly, thresholdSpec.Anomaly) || len(healthySpec.Anomaly) != 0 {
			t.Fatal("stall-healthy anomaly set", spec.Anomaly, thresholdSpec.Anomaly)
		}
		spec.Case, spec.Anomaly = healthySpec.Case, healthySpec.Anomaly
		if HashJSON(spec) != HashJSON(healthySpec) {
			t.Fatal("stall-healthy spec differs from healthy outside its name and anomaly set")
		}
	}
	for _, name := range []string{"stall-600ms-silent", "stall-healthy-silent", "stall-1200ms", "stall-interval-healthy", "stall"} {
		if _, _, err := Fixture(name, 1, "source"); err == nil || !strings.Contains(err.Error(), "unknown fixed case") {
			t.Fatal("accepted", name, err)
		}
	}
}

func TestStallCasesCarryPauseLabels(t *testing.T) {
	for _, name := range []string{"stall-600ms", "stall-2400ms", "stall-interval-600ms", "stall-interval-2400ms", "stall-healthy"} {
		x := &measurements{spec: Spec{Case: name, Anomaly: []string{"n001"}}, cohort: map[string]string{}}
		if !x.pauseReference() {
			t.Fatal(name, "has no FP-analogue population")
		}
		if got := x.labels(Pair{Observer: "n001", Subject: "n002"}, true); !slices.Equal(got, []string{"running-target-exclusions", "FP-analogue"}) {
			t.Fatal(name, "impaired observer labels", got)
		}
		if got := x.labels(Pair{Observer: "n003", Subject: "n002"}, true); !slices.Equal(got, []string{"running-target-exclusions", "FP-analogue", "FP-minus-analogue"}) {
			t.Fatal(name, "healthy observer labels", got)
		}
		if got := x.labels(Pair{Observer: "n003", Subject: "n001"}, true); !slices.Equal(got, []string{"running-target-exclusions"}) {
			t.Fatal(name, "impaired subject labels", got)
		}
	}
}

// One node with 600 ms on every link: a direct round trip of 1.202 s misses
// the one-second window at health 0. The probe times out at one ProbeInterval
// with no NACK in time from any helper, so health rises by three, and the
// next probe, with a wider window, succeeds after the full round trip.
func TestStallDelayTimesOutOneProbeThenRaisesTheWindow(t *testing.T) {
	const slow = "n003"
	start := core.Instant(10 * time.Second)
	s := sim.Scenario{Code: "source", Protocol: core.DefaultConfig(), Seeds: sim.Seeds{Protocol: 1, Fault: 2, Schedule: 3}, Horizon: core.Instant(20 * time.Second), EventBudget: 1_000_000, DatagramCapacity: 1 << 20, StreamCapacity: 1 << 20, Latency: time.Millisecond}
	for i := range 8 {
		node := sim.Node{Identity: wire.Identity{Name: fmt.Sprintf("n%03d", i), Address: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)}), 7946)}}
		s.Nodes = append(s.Nodes, node)
		if i > 0 {
			s.Actions = append(s.Actions, sim.Action{At: core.Instant(time.Duration(i) * 10 * time.Millisecond), Kind: "join", Node: node.Identity.Name, Peer: "n000"})
		}
	}
	for _, a := range s.Nodes {
		for _, b := range s.Nodes {
			if from, to := a.Identity.Name, b.Identity.Name; from != to && (from == slow || to == slow) {
				s.Faults = append(s.Faults, sim.Fault{From: from, To: to, Start: start, End: s.Horizon, Delay: 600 * time.Millisecond})
			}
		}
	}
	var out bytes.Buffer
	if _, err := sim.Export(s, &out, sim.ExportOptions{}); err != nil {
		t.Fatal(err)
	}
	type probe struct {
		subject, outcome, health string
		started, finished        int64
	}
	var probes []*probe
	open := map[string]*probe{}
	health := "0"
	_, err := trace.Read(&out, func(raw json.RawMessage) error {
		var e trace.Event
		if err := json.Unmarshal(raw, &e); err != nil || e.Type != "event" {
			return err
		}
		var at int64
		if _, err := fmt.Sscan(e.Time, &at); err != nil {
			return err
		}
		for _, c := range e.Changes {
			if c.Node != slow {
				continue
			}
			switch {
			case c.Kind == "summary":
				health = c.Summary.Health
				for _, p := range probes {
					if p.finished == at && p.health == "" {
						p.health = health
					}
				}
			case c.Kind == "probe" && c.Phase == "direct" && at >= int64(start):
				p := &probe{subject: c.Subject, started: at}
				if health != "0" && len(probes) == 0 {
					return fmt.Errorf("health %s before the first delayed probe", health)
				}
				open[c.ID] = p
				probes = append(probes, p)
			case c.Kind == "probe" && c.Phase == "finished" && open[c.ID] != nil:
				open[c.ID].outcome, open[c.ID].finished = c.Outcome, at
				delete(open, c.ID)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(probes) < 2 {
		t.Fatal("fewer than two delayed probes", len(probes))
	}
	first, next := probes[0], probes[1]
	if first.outcome != "timeout" || first.finished-first.started != int64(time.Second) || first.health != "3" {
		t.Fatalf("first delayed probe: %+v; want timeout after one ProbeInterval at health 3", *first)
	}
	// Its health afterwards is not pinned: peers probing the slow node time
	// out too, and refuting their suspicion charges it again.
	if next.outcome != "success" || next.finished-next.started != int64(1202*time.Millisecond) {
		t.Fatalf("next probe: %+v; want success after a 1.202 s round trip", *next)
	}
}
