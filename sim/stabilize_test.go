// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package sim

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/modulecollective/lightpool/core"
	"github.com/modulecollective/lightpool/wire"
)

// Recovery after faults stop. A replicate is 3 to 6 nodes that join, suffer a
// random fault prefix drawn from the fault seed, and then run on a clean
// network to the horizon. The property is that the cluster returns to the
// truth: every running node holds every running node alive, and nobody is
// declared dead once the faults are long over.
//
// Timings are core.DefaultConfig with every duration divided by ten, so one
// replicate covers 200 probe intervals in about a tenth of a second. Every
// interval below is stated in probe intervals.

const (
	stabilizePI      = 100 * time.Millisecond
	stabilizeFrom    = core.Instant(10 * stabilizePI) // faults start no earlier
	stabilizeUntil   = core.Instant(60 * stabilizePI) // and end no later
	stabilizeHorizon = core.Instant(200 * stabilizePI)
)

func stabilizeConfig() core.Config {
	c := core.DefaultConfig()
	c.ProbeInterval /= 10
	c.ProbeTimeout /= 10
	c.PushPullInterval /= 10
	c.GossipInterval /= 10
	c.StreamTimeout /= 10
	c.GossipToDead /= 10
	return c
}

// stabilizeLateBound is when a death stops being explainable by the faults:
// the faults' end plus the longest suspicion core can run, the minimum
// timeout times SuspicionMaxMult. Below ten members the minimum is
// SuspicionMult probe intervals.
func stabilizeLateBound(c core.Config) core.Instant {
	return stabilizeUntil.Add(time.Duration(c.SuspicionMaxMult*c.SuspicionMult) * c.ProbeInterval)
}

// A fault class draws one replicate's faults. Durations are in probe
// intervals; every fault lies within [stabilizeFrom, stabilizeUntil].
type stabilizeClass struct {
	name string
	draw func(g *faultDraw)
}

type faultDraw struct {
	rng      *rand.Rand
	s        *Scenario
	names    []string
	lossUsed bool
}

// window draws a fault lasting lo to hi probe intervals inside the fault period.
func (g *faultDraw) window(lo, hi int) (core.Instant, core.Instant) {
	d := core.Instant(time.Duration(lo+g.rng.IntN(hi-lo+1)) * stabilizePI)
	start := stabilizeFrom + core.Instant(g.rng.Int64N(int64(stabilizeUntil-stabilizeFrom-d)+1))
	return start, start + d
}

// groups splits the nodes into two non-empty groups.
func (g *faultDraw) groups() (left, right []string) {
	for {
		left, right = nil, nil
		for _, n := range g.names {
			if g.rng.IntN(2) == 0 {
				left = append(left, n)
			} else {
				right = append(right, n)
			}
		}
		if len(left) > 0 && len(right) > 0 {
			return left, right
		}
	}
}

// cut faults every link crossing a two-group split, datagrams and streams. A
// one-way cut faults only the links from the first group to the second.
func (g *faultDraw) cut(lo, hi int, oneWay bool) {
	start, end := g.window(lo, hi)
	left, right := g.groups()
	for _, a := range left {
		for _, b := range right {
			g.s.Faults = append(g.s.Faults, Fault{From: a, To: b, Start: start, End: end, Drop: true, StreamFailure: true})
			if !oneWay {
				g.s.Faults = append(g.s.Faults, Fault{From: b, To: a, Start: start, End: end, Drop: true, StreamFailure: true})
			}
		}
	}
}

// loss drops 5% to 30% of datagrams on every directed link.
func (g *faultDraw) loss(lo, hi int) {
	start, end := g.window(lo, hi)
	ppm := 50_000 + g.rng.IntN(250_001)
	for _, a := range g.names {
		for _, b := range g.names {
			if a != b {
				g.s.Faults = append(g.s.Faults, Fault{From: a, To: b, Start: start, End: end, LossPPM: ppm})
			}
		}
	}
	g.lossUsed = true
}

// pause stops one node's core; its inputs wait, nothing is lost.
func (g *faultDraw) pause(lo, hi int) {
	start, end := g.window(lo, hi)
	g.s.Actions = append(g.s.Actions, Action{At: start, Kind: "pause", Node: g.names[g.rng.IntN(len(g.names))], Duration: time.Duration(end - start)})
}

// The cuts below the minimum suspicion timeout (4 intervals) and above the
// maximum (24) bracket it; "long" reaches past it by up to half the reaping
// delay.
var stabilizeClasses = []stabilizeClass{
	{"no faults", func(*faultDraw) {}},
	{"short symmetric cut", func(g *faultDraw) { g.cut(1, 3, false) }},
	{"long symmetric cut", func(g *faultDraw) { g.cut(16, 48, false) }},
	{"one-way cut", func(g *faultDraw) { g.cut(2, 48, true) }},
	{"uniform loss", func(g *faultDraw) { g.loss(5, 48) }},
	{"pause", func(g *faultDraw) { g.pause(2, 48) }},
	{"mixed", func(g *faultDraw) {
		for range 1 + g.rng.IntN(3) {
			switch k := g.rng.IntN(4); {
			case k == 0:
				g.cut(1, 48, false)
			case k == 1:
				g.cut(1, 48, true)
			case k == 2 && !g.lossUsed:
				g.loss(1, 48)
			default:
				g.pause(1, 48)
			}
		}
	}},
}

func stabilizeClassNamed(name string) stabilizeClass {
	for _, c := range stabilizeClasses {
		if c.name == name {
			return c
		}
	}
	panic(name)
}

// stabilizeScenario is replicate seed of class c. The fault seed alone draws
// the node count and the faults.
func stabilizeScenario(c stabilizeClass, seed uint64) Scenario {
	s := Scenario{
		Code: "test-reference", Protocol: stabilizeConfig(), Seeds: Seeds{seed, seed + 1<<32, seed + 2<<32},
		Horizon: stabilizeHorizon, EventBudget: 1 << 30, DatagramCapacity: 1 << 20, StreamCapacity: 1 << 20, Latency: time.Millisecond,
	}
	rng := rand.New(rand.NewPCG(s.Seeds.Fault, 0x737461626c65))
	g := &faultDraw{rng: rng, s: &s}
	for i := range 3 + rng.IntN(4) {
		name := fmt.Sprintf("n%03d", i)
		g.names = append(g.names, name)
		s.Nodes = append(s.Nodes, Node{Identity: wire.Identity{Name: name, Address: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)}), 7946)}})
		if i > 0 {
			s.Actions = append(s.Actions, Action{At: core.Instant(time.Duration(i) * 10 * time.Millisecond), Kind: "join", Node: name, Peer: "n000"})
		}
	}
	c.draw(g)
	return s
}

type stabilizeOutcome struct {
	class string // converged, split, late death or unsettled
	// split: observer→member pairs dead or absent at the horizon.
	// late: deaths of running members after stabilizeLateBound.
	// suspect: pairs still suspect at the horizon.
	split, late, suspect []string
}

func (o stabilizeOutcome) String() string {
	var parts []string
	for _, p := range []struct {
		name  string
		pairs []string
	}{{"split", o.split}, {"late", o.late}, {"suspect", o.suspect}} {
		if len(p.pairs) > 0 {
			parts = append(parts, p.name+"="+strings.Join(p.pairs, ","))
		}
	}
	return o.class + " " + strings.Join(parts, " ")
}

// classifyStabilize reads a replicate's Result: the measurements at the
// horizon and the dead notifications in the trace.
func classifyStabilize(t testing.TB, r Result) stabilizeOutcome {
	t.Helper()
	var o stabilizeOutcome
	running := map[string]bool{}
	for _, m := range r.Measurements {
		running[m.Name] = m.Running
	}
	for _, m := range r.Measurements {
		if !m.Running {
			continue
		}
		held := map[string]wire.State{}
		for _, n := range m.Snapshot.Members {
			held[n.Name] = n.State
		}
		for _, n := range r.Measurements {
			if !n.Running {
				continue
			}
			pair := m.Name + "→" + n.Name
			switch st, ok := held[n.Name]; {
			case !ok || st == wire.Dead || st == wire.Left:
				o.split = append(o.split, pair)
			case st == wire.Suspect:
				o.suspect = append(o.suspect, pair)
			}
		}
	}
	bound := stabilizeLateBound(r.Manifest.Scenario.Protocol)
	for _, tr := range r.Trace {
		if tr.Time <= bound {
			continue
		}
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
			if n.Kind == "leave" && n.Member.State == wire.Dead && running[n.Member.Name] {
				o.late = append(o.late, fmt.Sprintf("%s→%s@%s", tr.Node, n.Member.Name, time.Duration(tr.Time)))
			}
		}
	}
	switch {
	case len(o.split) > 0:
		o.class = "split"
	case len(o.late) > 0:
		o.class = "late death"
	case len(o.suspect) > 0:
		o.class = "unsettled"
	default:
		o.class = "converged"
	}
	return o
}

func runStabilize(t testing.TB, c stabilizeClass, seed uint64) stabilizeOutcome {
	t.Helper()
	return classifyStabilize(t, run(t, stabilizeScenario(c, seed)))
}

// stabilizeAlwaysOn are the classes in which the sweep at the commit that
// added this test saw every replicate converge; the knowledge topic
// formal-methods has the sweep's table. Seeds 1 to 8 of each.
var stabilizeAlwaysOn = []string{"no faults", "short symmetric cut", "uniform loss", "pause"}

// TestStabilize fails on any split or late death in the classes the
// baseline is known to recover from.
func TestStabilize(t *testing.T) {
	for _, name := range stabilizeAlwaysOn {
		c := stabilizeClassNamed(name)
		for seed := uint64(1); seed <= 8; seed++ {
			t.Run(fmt.Sprintf("%s/seed%d", name, seed), func(t *testing.T) {
				t.Parallel()
				if o := runStabilize(t, c, seed); o.class != "converged" {
					t.Errorf("did not return to the truth: %v", o)
				}
			})
		}
	}
}

// TestStabilizeSweep runs 200 replicates of every class and logs the
// classification counts with the seeds of every replicate that did not
// converge. The baseline is known to split after long cuts (run
// healed-partition-stays-split), so it reports and does not fail. It takes
// about a minute, so it runs only when asked:
//
//	LIGHTPOOL_STABILIZE_SWEEP=1 go test ./sim -run TestStabilizeSweep -v -timeout 30m
func TestStabilizeSweep(t *testing.T) {
	if os.Getenv("LIGHTPOOL_STABILIZE_SWEEP") != "1" {
		t.Skip("set LIGHTPOOL_STABILIZE_SWEEP=1 to run the sweep")
	}
	const replicates = 200
	outcomes := make([][]stabilizeOutcome, len(stabilizeClasses))
	t.Run("classes", func(t *testing.T) {
		for i, c := range stabilizeClasses {
			outcomes[i] = make([]stabilizeOutcome, replicates)
			for seed := range replicates {
				t.Run(fmt.Sprintf("%s/seed%d", c.name, seed+1), func(t *testing.T) {
					t.Parallel()
					outcomes[i][seed] = runStabilize(t, c, uint64(seed+1))
				})
			}
		}
	})
	kinds := []string{"converged", "split", "late death", "unsettled"}
	var b strings.Builder
	fmt.Fprintf(&b, "\n| Class | Runs | %s |\n|---|---|%s\n", strings.Join(kinds, " | "), strings.Repeat("---|", len(kinds)))
	var seeds strings.Builder
	for i, c := range stabilizeClasses {
		counts := map[string]int{}
		for seed, o := range outcomes[i] {
			counts[o.class]++
			if o.class != "converged" {
				fmt.Fprintf(&seeds, "%s seed %d: %v\n", c.name, seed+1, o)
			}
		}
		row := make([]string, len(kinds))
		for j, k := range kinds {
			row[j] = fmt.Sprint(counts[k])
		}
		fmt.Fprintf(&b, "| %s | %d | %s |\n", c.name, replicates, strings.Join(row, " | "))
	}
	t.Log(b.String() + "\n" + seeds.String())
}
