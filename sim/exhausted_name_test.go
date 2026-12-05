// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package sim

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modulecollective/lightpool/core"
	"github.com/modulecollective/lightpool/wire"
)

// A member named at wire.MaxIncarnation cannot refute an accusation at that
// incarnation. These tests measure what that costs: one forged record, sent
// once, and the cluster's view of the member afterwards. SECURITY.md and the
// knowledge entry on the incarnation cap cite them.

const (
	cappedTarget    = "n007"
	cappedRecipient = "n001"
	cappedSender    = "n002"
	cappedForgedAt  = core.Instant(15 * time.Second)
)

// cappedCluster is n nodes at core.DefaultConfig with 1 ms latency, joined
// through n000 as in experiment.Fixture.
func cappedCluster(n int, seed uint64, horizon time.Duration) Scenario {
	s := Scenario{
		Code: "test-reference", Protocol: core.DefaultConfig(), Seeds: Seeds{seed, seed + 1<<32, seed + 2<<32},
		Horizon: core.Instant(horizon), EventBudget: 1 << 30, DatagramCapacity: 1 << 20, StreamCapacity: 1 << 20, Latency: time.Millisecond,
	}
	for i := range n {
		name := fmt.Sprintf("n%03d", i)
		s.Nodes = append(s.Nodes, Node{Identity: wire.Identity{Name: name, Address: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, byte(2 + i/250), byte(i%250 + 1)}), 7946)}})
		if i > 0 {
			s.Actions = append(s.Actions, Action{At: core.Instant(time.Duration(i) * 10 * time.Millisecond), Kind: "join", Node: name, Peer: "n000"})
		}
	}
	return s
}

// forgeCapped encodes one record naming the target at the incarnation cap.
func forgeCapped(t testing.TB, s Scenario, state wire.State) []byte {
	t.Helper()
	accusation := &wire.Accusation{Node: cappedTarget, Incarnation: wire.MaxIncarnation, From: cappedSender}
	var m wire.Message
	switch state {
	case wire.Suspect:
		m.Suspect = accusation
	case wire.Dead:
		m.Dead = accusation
	case wire.Alive:
		for _, n := range s.Nodes {
			if n.Identity.Name == cappedTarget {
				m.Alive = &wire.Member{Identity: n.Identity, Incarnation: wire.MaxIncarnation, State: wire.Alive}
			}
		}
	}
	b, err := wire.Encode([]wire.Message{m}, wire.Options{Label: s.Protocol.Label})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func injectCapped(t testing.TB, s *Scenario, state wire.State) {
	s.Actions = append(s.Actions, Action{At: cappedForgedAt, Kind: "inject", Node: cappedRecipient, Peer: cappedSender, Data: forgeCapped(t, *s, state)})
}

// uniformLoss drops ppm of every datagram on every directed link.
func uniformLoss(s *Scenario, ppm int) {
	for _, a := range s.Nodes {
		for _, b := range s.Nodes {
			if a.Identity.Name != b.Identity.Name {
				s.Faults = append(s.Faults, Fault{From: a.Identity.Name, To: b.Identity.Name, Start: 0, End: s.Horizon + 1, LossPPM: ppm})
			}
		}
	}
}

type cappedOutcome struct {
	deaths      int          // observer notifications that the target is dead
	alive       int          // observers holding the target alive at the horizon
	observers   int          // nodes other than the target
	capHolders  int          // observers holding the target at the cap
	selfAtCap   bool         // the target holds itself at the cap
	targetAlive bool         // the target process is running
	lastRejoin  core.Instant // last observer's join notification for the target
	lastDeath   core.Instant
}

func (o cappedOutcome) String() string {
	return fmt.Sprintf("deaths=%d alive=%d/%d capHolders=%d selfAtCap=%v lastDeath=%s lastRejoin=%s",
		o.deaths, o.alive, o.observers, o.capHolders, o.selfAtCap, time.Duration(o.lastDeath), time.Duration(o.lastRejoin))
}

func observeCapped(t testing.TB, r Result) cappedOutcome {
	t.Helper()
	var o cappedOutcome
	for _, tr := range r.Trace {
		for _, raw := range tr.Effects {
			var e tagged
			if err := json.Unmarshal(raw, &e); err != nil {
				t.Fatal(err)
			}
			if e.Kind != "core.Notification" {
				continue
			}
			var n core.Notification
			if err := json.Unmarshal(e.Effect, &n); err != nil {
				t.Fatal(err)
			}
			if n.Member.Name != cappedTarget || tr.Node == cappedTarget {
				continue
			}
			switch {
			case n.Kind == "leave" && n.Member.State == wire.Dead:
				o.deaths++
				o.lastDeath = tr.Time
			case n.Kind == "join":
				o.lastRejoin = tr.Time
			}
		}
	}
	for _, m := range r.Measurements {
		for _, n := range m.Snapshot.Members {
			if n.Name != cappedTarget {
				continue
			}
			if m.Name == cappedTarget {
				o.targetAlive = m.Running
				o.selfAtCap = n.Incarnation == wire.MaxIncarnation
				continue
			}
			if n.State == wire.Alive {
				o.alive++
			}
			if n.Incarnation == wire.MaxIncarnation {
				o.capHolders++
			}
		}
		if m.Name != cappedTarget {
			o.observers++
		}
	}
	return o
}

func runCapped(t testing.TB, s Scenario) cappedOutcome {
	t.Helper()
	return observeCapped(t, run(t, s))
}

func TestInjectValidation(t *testing.T) {
	s := cappedCluster(3, 1, time.Second)
	frame := forgeCapped(t, s, wire.Suspect)
	for name, a := range map[string]Action{
		"unknown peer":    {At: 1, Kind: "inject", Node: "n001", Peer: "n009", Data: frame},
		"empty peer":      {At: 1, Kind: "inject", Node: "n001", Data: frame},
		"unknown node":    {At: 1, Kind: "inject", Node: "n009", Peer: "n002", Data: frame},
		"undecodable":     {At: 1, Kind: "inject", Node: "n001", Peer: "n002", Data: frame[:len(frame)-1]},
		"empty frame":     {At: 1, Kind: "inject", Node: "n001", Peer: "n002"},
		"different label": {At: 1, Kind: "inject", Node: "n001", Peer: "n002", Data: labelled(t, "other")},
	} {
		bad := s
		bad.Actions = append(append([]Action(nil), s.Actions...), a)
		if err := Validate(bad); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	good := s
	good.Actions = append(append([]Action(nil), s.Actions...), Action{At: 1, Kind: "inject", Node: "n001", Peer: "n002", Data: frame})
	if err := Validate(good); err != nil {
		t.Fatal(err)
	}
}

func labelled(t testing.TB, label string) []byte {
	b, err := wire.Encode([]wire.Message{{Suspect: &wire.Accusation{Node: "n000", From: "n001", Incarnation: 1}}}, wire.Options{Label: label})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestInjectedFrameReachesOnlyItsRecipient pins the action's delivery: the
// action is traced at the recipient, whose core acts on the frame, and nothing
// like it happens without the injection. TestExportInjectedTraffic pins that
// the claimed sender sends nothing.
func TestInjectedFrameReachesOnlyItsRecipient(t *testing.T) {
	s := cappedCluster(3, 1, 2*time.Second)
	s.Actions = append(s.Actions, Action{At: core.Instant(time.Second), Kind: "inject", Node: "n001", Peer: "n002", Data: labelled(t, s.Protocol.Label)})
	plain := s
	plain.Actions = plain.Actions[:len(plain.Actions)-1]
	with, without := run(t, s), run(t, plain)
	found := false
	for _, tr := range with.Trace {
		if tr.Kind == "action:inject" {
			found = true
			if tr.Node != "n001" || tr.Time != core.Instant(time.Second) {
				t.Fatalf("inject traced as %+v", tr)
			}
		}
	}
	if !found {
		t.Fatal("inject not traced")
	}
	// n001 starts suspecting n000 and gossips the accusation; n000 refutes it.
	// Without the injection nobody refutes anything.
	refuted := false
	for _, tr := range with.Trace {
		if tr.Node != "n000" || tr.Time < core.Instant(time.Second) {
			continue
		}
		for _, raw := range tr.Effects {
			var e tagged
			_ = json.Unmarshal(raw, &e)
			var n core.Notification
			if e.Kind == "core.Notification" && json.Unmarshal(e.Effect, &n) == nil && n.Kind == "refute" {
				refuted = true
			}
		}
	}
	if !refuted {
		t.Fatal("injected accusation never reached its subject")
	}
	for _, tr := range without.Trace {
		for _, raw := range tr.Effects {
			var e tagged
			_ = json.Unmarshal(raw, &e)
			var n core.Notification
			if e.Kind == "core.Notification" && json.Unmarshal(e.Effect, &n) == nil && n.Kind == "refute" {
				t.Fatal("control refuted without an accusation")
			}
		}
	}
}

// TestCappedNameReturnsAtTheCap pins the first SECURITY.md claim: an accusation
// at the cap removes the member from every view, and it comes back, still at
// the cap, once every member has dropped the dead entry.
func TestCappedNameReturnsAtTheCap(t *testing.T) {
	t.Parallel()
	s := cappedCluster(32, 1, 900*time.Second)
	injectCapped(t, &s, wire.Suspect)
	o := runCapped(t, s)
	t.Log(o)
	if o.deaths < o.observers || o.alive != o.observers || o.capHolders != o.observers || !o.selfAtCap {
		t.Fatalf("capped name did not return at the cap: %v", o)
	}
}

// TestCappedNameCannotRefute pins the second: after the first return, an
// ordinary 5 s pause costs another cluster-wide death that an uncapped member
// refutes.
func TestCappedNameCannotRefute(t *testing.T) {
	t.Parallel()
	pause := Action{At: core.Instant(300 * time.Second), Kind: "pause", Node: cappedTarget, Duration: 5 * time.Second}
	control := cappedCluster(32, 1, 900*time.Second)
	control.Actions = append(control.Actions, pause)
	if o := runCapped(t, control); o.deaths != 0 || o.alive != o.observers {
		t.Fatalf("uncapped member did not refute a 5 s pause: %v", o)
	}
	capped := cappedCluster(32, 1, 900*time.Second)
	injectCapped(t, &capped, wire.Suspect)
	capped.Actions = append(capped.Actions, pause)
	o := runCapped(t, capped)
	t.Log(o)
	if o.deaths < 2*o.observers || o.alive != o.observers {
		t.Fatalf("capped member refuted a pause or never returned: %v", o)
	}
}

// TestCappedNameRestart pins the operator remedy: a quick restart is pulled
// back to the cap, and staying stopped until every member has dropped the
// record clears it.
func TestCappedNameRestart(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		stopped time.Duration
		cleared bool
	}{{"after 5s", 5 * time.Second, false}, {"after 150s", 150 * time.Second, true}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := cappedCluster(32, 1, 900*time.Second)
			injectCapped(t, &s, wire.Suspect)
			restartCapped(&s, 300*time.Second, c.stopped)
			o := runCapped(t, s)
			t.Log(o)
			if !o.targetAlive || o.alive != o.observers {
				t.Fatalf("restarted member not alive everywhere: %v", o)
			}
			if c.cleared && (o.capHolders != 0 || o.selfAtCap) {
				t.Fatalf("restart after every member dropped the record kept the cap: %v", o)
			}
			if !c.cleared && (o.capHolders != o.observers || !o.selfAtCap) {
				t.Fatalf("quick restart escaped the cap: %v", o)
			}
		})
	}
}

func restartCapped(s *Scenario, at, stopped time.Duration) {
	s.Actions = append(s.Actions,
		Action{At: core.Instant(at), Kind: "crash", Node: cappedTarget},
		Action{At: core.Instant(at + stopped), Kind: "start", Node: cappedTarget},
		Action{At: core.Instant(at + stopped + 10*time.Millisecond), Kind: "join", Node: cappedTarget, Peer: "n000"})
}

// TestCappedNameSweep reruns the design pilot over more seeds and a 128-node
// cluster. It asserts only that every run ends with every observer holding the
// target alive; the logged table is the evidence the knowledge entry cites.
// It takes minutes, and CI runs the suite without -short under -race, so it
// runs only when asked:
//
//	LIGHTPOOL_CAPPED_SWEEP=1 go test ./sim -run TestCappedNameSweep -v -timeout 60m
func TestCappedNameSweep(t *testing.T) {
	if os.Getenv("LIGHTPOOL_CAPPED_SWEEP") != "1" {
		t.Skip("set LIGHTPOOL_CAPPED_SWEEP=1 to run the sweep")
	}
	type arm struct {
		name  string
		nodes int
		seeds int
		build func(*Scenario)
	}
	horizon := 900 * time.Second
	arms := []arm{
		{"control, 10% loss", 32, 4, func(s *Scenario) { uniformLoss(s, 100_000) }},
		{"alive at cap", 32, 1, func(s *Scenario) { injectCapped(t, s, wire.Alive) }},
		{"alive at cap, 10% loss", 32, 3, func(s *Scenario) { injectCapped(t, s, wire.Alive); uniformLoss(s, 100_000) }},
		{"suspect at cap", 32, 16, func(s *Scenario) { injectCapped(t, s, wire.Suspect) }},
		{"suspect at cap, 10% loss", 32, 4, func(s *Scenario) { injectCapped(t, s, wire.Suspect); uniformLoss(s, 100_000) }},
		{"dead at cap", 32, 16, func(s *Scenario) { injectCapped(t, s, wire.Dead) }},
		{"suspect at cap, observer paused 45s from 50s", 32, 3, func(s *Scenario) {
			injectCapped(t, s, wire.Suspect)
			s.Actions = append(s.Actions, Action{At: core.Instant(50 * time.Second), Kind: "pause", Node: "n013", Duration: 45 * time.Second})
		}},
		{"suspect at cap, 128 nodes", 128, 4, func(s *Scenario) { injectCapped(t, s, wire.Suspect) }},
	}
	type row struct {
		arm      string
		outcomes []cappedOutcome
	}
	rows := make([]row, len(arms))
	t.Run("arms", func(t *testing.T) {
		for i, a := range arms {
			rows[i] = row{arm: a.name, outcomes: make([]cappedOutcome, a.seeds)}
			for seed := range a.seeds {
				t.Run(fmt.Sprintf("%s/seed%d", a.name, seed+1), func(t *testing.T) {
					t.Parallel()
					s := cappedCluster(a.nodes, uint64(seed+1), horizon)
					a.build(&s)
					o := runCapped(t, s)
					rows[i].outcomes[seed] = o
					if !o.targetAlive || o.alive != o.observers {
						t.Errorf("observers not all holding the target alive at %s: %v", horizon, o)
					}
				})
			}
		}
	})
	var b strings.Builder
	fmt.Fprintf(&b, "\n| Arm | Runs | Deaths per run | Last death | Last rejoin | Cap holders at %s |\n|---|---|---|---|---|---|\n", horizon)
	for _, r := range rows {
		var deaths []string
		var lastDeath, lastRejoin []time.Duration
		holders := map[int]int{}
		for _, o := range r.outcomes {
			deaths = append(deaths, fmt.Sprint(o.deaths))
			if o.deaths > 0 {
				lastDeath = append(lastDeath, time.Duration(o.lastDeath).Round(time.Second))
				lastRejoin = append(lastRejoin, time.Duration(o.lastRejoin).Round(time.Second))
			}
			holders[o.capHolders]++
		}
		fmt.Fprintf(&b, "| %s | %d | %s | %s | %s | %v |\n", r.arm, len(r.outcomes), strings.Join(deaths, " "), span(lastDeath), span(lastRejoin), holders)
	}
	t.Log(b.String())
}

func span(ds []time.Duration) string {
	if len(ds) == 0 {
		return "-"
	}
	slices.Sort(ds)
	if ds[0] == ds[len(ds)-1] {
		return ds[0].String()
	}
	return ds[0].String() + "–" + ds[len(ds)-1].String()
}
