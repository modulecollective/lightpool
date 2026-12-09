// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package core

import (
	"fmt"
	"testing"

	"github.com/modulecollective/lightpool/wire"
)

// The record rules are the part of the protocol a single observer decides
// alone: what it believes about a member after a sequence of alive, suspect,
// dead and left records. TestRecordRules enumerates every sequence of up to
// three records about one member, delivered to a fresh core through Step, and
// checks three properties of the code that ships:
//
//   - A1: the observer's incarnation for a member never decreases while the
//     entry exists.
//   - A2: an alive record at an incarnation above every delivered record, at
//     the member's address, leaves the member alive at that incarnation.
//   - A3: a dead or left member becomes alive only through an alive record at
//     a strictly higher incarnation.
//
// Order independence is deliberately not asserted: two records about one
// member can leave different beliefs depending on arrival order, and whether
// they should not is run record-order-dependence's question.

const ruleSubject = "b"

// ruleRecord is one record about ruleSubject in the enumerated domain.
type ruleRecord struct {
	kind string // alive, suspect, dead or left
	inc  uint64
	from string // the accuser; a left record's accuser is the subject itself
}

func (r ruleRecord) String() string {
	if r.kind == "suspect" || r.kind == "dead" {
		return fmt.Sprintf("%s@%d/%s", r.kind, r.inc, r.from)
	}
	return fmt.Sprintf("%s@%d", r.kind, r.inc)
}

func (r ruleRecord) message() wire.Message {
	switch r.kind {
	case "alive":
		return wire.Message{Alive: &wire.Member{Identity: identity(ruleSubject, 2), Incarnation: r.inc, State: wire.Alive}}
	case "suspect":
		return wire.Message{Suspect: &wire.Accusation{Node: ruleSubject, Incarnation: r.inc, From: r.from}}
	case "dead":
		return wire.Message{Dead: &wire.Accusation{Node: ruleSubject, Incarnation: r.inc, From: r.from}}
	case "left":
		return wire.Message{Dead: &wire.Accusation{Node: ruleSubject, Incarnation: r.inc, From: ruleSubject}}
	}
	panic(r.kind)
}

// ruleDomain is alive, suspect, dead and left at incarnations 1 to 3, with
// suspicions from two accusers so a second suspicion can count as a
// confirmation.
func ruleDomain() []ruleRecord {
	var out []ruleRecord
	for inc := uint64(1); inc <= 3; inc++ {
		out = append(out,
			ruleRecord{kind: "alive", inc: inc},
			ruleRecord{kind: "suspect", inc: inc, from: "c"},
			ruleRecord{kind: "suspect", inc: inc, from: "d"},
			ruleRecord{kind: "dead", inc: inc, from: "c"},
			ruleRecord{kind: "left", inc: inc},
		)
	}
	return out
}

// ruleSequences is every sequence of 1 to max records from the domain.
func ruleSequences(max int) [][]ruleRecord {
	domain := ruleDomain()
	var out [][]ruleRecord
	frontier := [][]ruleRecord{nil}
	for range max {
		var next [][]ruleRecord
		for _, prefix := range frontier {
			for _, r := range domain {
				seq := append(append([]ruleRecord(nil), prefix...), r)
				next = append(next, seq)
			}
		}
		out = append(out, next...)
		frontier = next
	}
	return out
}

// ruleObserver is "a" holding b, c and d alive at incarnation 1. Four members
// give a suspicion a confirmation target above zero.
func ruleObserver(t testing.TB) *Core {
	t.Helper()
	c := testCore(t)
	add(t, c, "c", 3)
	add(t, c, "d", 4)
	return c
}

// deliver sends one record in its own datagram from c and drains the deferred
// work it schedules, so records apply in delivery order.
func deliver(t testing.TB, c *Core, m wire.Message) {
	t.Helper()
	es := step(t, c, c.now, Datagram{From: identity("c", 3).Address, Received: c.now, Messages: []wire.Message{m}})
	for len(es) > 0 {
		var next []Effect
		for _, e := range es {
			if d, ok := e.(Defer); ok {
				next = append(next, step(t, c, c.now, Work(d))...)
			}
		}
		es = next
	}
}

// checkMonotone reports A1 for every member held both before and after.
func checkMonotone(before, after map[string]wire.Member) error {
	for name, b := range before {
		if a, ok := after[name]; ok && a.Incarnation < b.Incarnation {
			return fmt.Errorf("A1: %s incarnation fell from %d to %d", name, b.Incarnation, a.Incarnation)
		}
	}
	return nil
}

// checkRevival reports A3 for a step that delivered r, or no record if r is nil.
func checkRevival(before, after map[string]wire.Member, r *wire.Member) error {
	for name, b := range before {
		a, ok := after[name]
		if !ok || (b.State != wire.Dead && b.State != wire.Left) || a.State != wire.Alive {
			continue
		}
		if r == nil || r.Name != name || r.Incarnation <= b.Incarnation {
			return fmt.Errorf("A3: %s went from state %d at %d to alive at %d", name, b.State, b.Incarnation, a.Incarnation)
		}
	}
	return nil
}

func members(c *Core) map[string]wire.Member {
	out := make(map[string]wire.Member, len(c.nodes))
	for name, n := range c.nodes {
		out[name] = n.Clone()
	}
	return out
}

func TestRecordRules(t *testing.T) {
	sequences := ruleSequences(3)
	failures := 0
	for _, seq := range sequences {
		c := ruleObserver(t)
		var top uint64 = 1
		for _, r := range seq {
			before := members(c)
			m := r.message()
			deliver(t, c, m)
			after := members(c)
			err := checkMonotone(before, after)
			if err == nil {
				err = checkRevival(before, after, m.Alive)
			}
			if err != nil {
				failures++
				t.Errorf("%v: after %v: %v", seq, r, err)
				break
			}
			top = max(top, r.inc)
		}
		refute := ruleRecord{kind: "alive", inc: top + 1}
		deliver(t, c, refute.message())
		if got := c.nodes[ruleSubject]; got == nil || got.State != wire.Alive || got.Incarnation != top+1 {
			failures++
			t.Errorf("%v: A2: alive@%d left the member at %+v", seq, top+1, got)
		}
	}
	t.Logf("checked %d record sequences of length 1 to 3 over %d records; %d failed", len(sequences), len(ruleDomain()), failures)
}
