// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package core

import (
	"cmp"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modulecollective/lightpool/wire"
)

// FuzzStep decodes its input into a sequence of events for one core that
// knows two peers, and checks invariants after every Step:
//
//   - Step returns no error. It errs only on driver faults (time moving
//     backwards, a receive time after the processing time, an invalid
//     message), and the decoder produces none of them.
//   - A1 and A3 of TestRecordRules, on every step, with the reclaim
//     exception below.
//   - Self is present, alive while the core has not left, and left after.
//   - Until the core stops, a member is suspect exactly when a suspicion
//     timer is armed for it, and that timer is one the core armed and has
//     neither cancelled nor seen fire.
//   - Every Cancel names a timer that is armed and not yet cancelled or
//     fired.
//
// Tokens are drawn from the effects the core emitted, recent first, and a
// quarter of draws are stale: already consumed, cancelled, or from another
// lifetime.
//
// The reclaim exception: an alive record at a new address takes over a left
// name at any incarnation, replacing the entry (TestProbeFailureUsesProbedMembership
// pins it). A1 and A3 compare incarnations of one entry, so a step that moves
// a left name to a new address is exempt from both.

const (
	opAdvance = iota
	opFire
	opWork
	opDatagram
	opSent
	opStream
	opAccept
	opCommand
	opCount
)

const (
	msgPing = iota
	msgIndirect
	msgAck
	msgNack
	msgAlive
	msgSuspect
	msgDead
	msgExchange
	msgCount
)

// fuzzNames are self, the two known peers and a stranger; ports 1 to 4.
var fuzzNames = []string{"a", "b", "c", "d"}

type fuzzInput struct{ b []byte }

func (r *fuzzInput) more() bool { return len(r.b) > 0 }

func (r *fuzzInput) next() byte {
	if len(r.b) == 0 {
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *fuzzInput) pick(n int) int { return int(r.next()) % n }

type fuzzHarness struct {
	t             testing.TB
	c             *Core
	now           Instant
	armed         map[Timer]Instant // armed, neither cancelled nor fired
	spent         []Timer           // cancelled or fired
	defers, sends []Token
	streams       []Token
	sequences     []uint64
	commands      uint64
	accepts       uint64
	events        []Event // delivered so far, printed on failure
}

func fuzzConfig() Config {
	c := DefaultConfig()
	c.ProbeTimeout = 100 * time.Millisecond
	c.GossipInterval = 200 * time.Millisecond
	c.PushPullInterval = 5 * time.Second
	c.StreamTimeout = time.Second
	c.GossipToDead = 3 * time.Second
	// The decoder's fifth sender, 10.0.0.1, is outside the admitted prefix.
	c.Allowed = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	return c
}

func newFuzzHarness(t testing.TB) *fuzzHarness {
	c, err := New(fuzzConfig(), identity("a", 1), Seed{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	h := &fuzzHarness{t: t, c: c, armed: map[Timer]Instant{}}
	h.step(Start{})
	for j, name := range []string{"b", "c"} {
		m := wire.Member{Identity: identity(name, uint16(j+2)), Incarnation: 1}
		h.step(Datagram{From: m.Address, Received: h.now, Messages: []wire.Message{{Alive: &m}}})
		h.step(Work{ID: h.defers[len(h.defers)-1]})
	}
	return h
}

func (h *fuzzHarness) fail(format string, args ...any) {
	h.t.Helper()
	var trail strings.Builder
	for _, e := range h.events {
		trail.WriteString("\n  " + describe(e))
	}
	h.t.Fatalf("step %d at %d: %s\nevents:%s", len(h.events), h.now, fmt.Sprintf(format, args...), trail.String())
}

// step delivers one event and checks every invariant against its effects.
func (h *fuzzHarness) step(e Event) {
	h.t.Helper()
	h.events = append(h.events, e)
	before := members(h.c)
	wasLeft := h.c.left
	if f, ok := e.(Fired); ok {
		if at, live := h.armed[f.Timer]; live && at <= h.now {
			delete(h.armed, f.Timer)
			h.spent = append(h.spent, f.Timer)
		}
	}
	effects, err := h.c.Step(h.now, e)
	if err != nil {
		h.fail("error %v", err)
	}
	for _, f := range effects {
		switch f := f.(type) {
		case Arm:
			h.armed[f.Timer] = f.At
		case Cancel:
			if _, ok := h.armed[f.Timer]; !ok {
				h.fail("Cancel of %+v, which is not armed", f.Timer)
			}
			delete(h.armed, f.Timer)
			h.spent = append(h.spent, f.Timer)
		case Defer:
			h.defers = append(h.defers, f.ID)
		case SendDatagram:
			h.sends = append(h.sends, f.ID)
			for _, m := range f.Messages {
				switch {
				case m.Ping != nil:
					h.sequences = append(h.sequences, m.Ping.Sequence)
				case m.Indirect != nil:
					h.sequences = append(h.sequences, m.Indirect.Sequence)
				}
			}
		case OpenStream:
			h.streams = append(h.streams, f.ID)
		}
	}
	after := members(h.c)
	exempt := reclaimed(before, after)
	if err := checkMonotone(without(before, exempt), after); err != nil {
		h.fail("%v", err)
	}
	if err := checkOutbid(without(before, exempt), after); err != nil {
		h.fail("%v", err)
	}
	h.checkSelf(wasLeft)
	h.checkSuspicion()
}

// describe prints an event with its messages spelled out.
func describe(e Event) string {
	var ms []wire.Message
	switch e := e.(type) {
	case Datagram:
		ms = e.Messages
		e.Messages = nil
		return fmt.Sprintf("%T%+v %s", e, e, describeMessages(ms))
	case StreamMessage:
		ms = e.Messages
		e.Messages = nil
		return fmt.Sprintf("%T%+v %s", e, e, describeMessages(ms))
	}
	return fmt.Sprintf("%T%+v", e, e)
}

func describeMessages(ms []wire.Message) string {
	var parts []string
	for _, m := range ms {
		switch {
		case m.Ping != nil:
			parts = append(parts, fmt.Sprintf("ping%+v", *m.Ping))
		case m.Indirect != nil:
			parts = append(parts, fmt.Sprintf("indirect%+v", *m.Indirect))
		case m.Ack != nil:
			parts = append(parts, fmt.Sprintf("ack%+v", *m.Ack))
		case m.Nack != nil:
			parts = append(parts, fmt.Sprintf("nack%+v", *m.Nack))
		case m.Alive != nil:
			parts = append(parts, fmt.Sprintf("alive%+v", *m.Alive))
		case m.Suspect != nil:
			parts = append(parts, fmt.Sprintf("suspect%+v", *m.Suspect))
		case m.Dead != nil:
			parts = append(parts, fmt.Sprintf("dead%+v", *m.Dead))
		case m.Exchange != nil:
			parts = append(parts, fmt.Sprintf("exchange%+v", m.Exchange.Members))
		}
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// checkOutbid is A3 for a step that may apply records from anywhere: a
// datagram's deferred work, an exchange merge, a suspicion expiry. Only an
// alive record revives an entry, so the entry's new incarnation is the
// record's.
func checkOutbid(before, after map[string]wire.Member) error {
	for name, b := range before {
		a, ok := after[name]
		if ok && (b.State == wire.Dead || b.State == wire.Left) && a.State == wire.Alive && a.Incarnation <= b.Incarnation {
			return fmt.Errorf("A3: %s went from state %d at %d to alive at %d", name, b.State, b.Incarnation, a.Incarnation)
		}
	}
	return nil
}

// reclaimed names the left entries an alive record at a new address replaced.
func reclaimed(before, after map[string]wire.Member) map[string]bool {
	out := map[string]bool{}
	for name, b := range before {
		if a, ok := after[name]; ok && b.State == wire.Left && a.Address != b.Address {
			out[name] = true
		}
	}
	return out
}

func without(m map[string]wire.Member, drop map[string]bool) map[string]wire.Member {
	if len(drop) == 0 {
		return m
	}
	out := make(map[string]wire.Member, len(m))
	for k, v := range m {
		if !drop[k] {
			out[k] = v
		}
	}
	return out
}

func (h *fuzzHarness) checkSelf(wasLeft bool) {
	h.t.Helper()
	self := h.c.nodes[h.c.self]
	switch {
	case self == nil:
		h.fail("self is absent")
	case !h.c.left && self.State != wire.Alive:
		h.fail("self is %d without having left", self.State)
	case h.c.left && self.State != wire.Left:
		h.fail("self is %d after leaving", self.State)
	case wasLeft && !h.c.left:
		h.fail("core un-left")
	}
}

func (h *fuzzHarness) checkSuspicion() {
	h.t.Helper()
	if h.c.stopped {
		return
	}
	for name, n := range h.c.nodes {
		d, armed := h.c.timers["suspect:"+name]
		if (n.State == wire.Suspect) != armed {
			h.fail("%s is %d with suspicion timer armed=%v", name, n.State, armed)
		}
		if armed {
			if _, ok := h.armed[d.timer]; !ok {
				h.fail("%s's suspicion timer %+v was never armed or is spent", name, d.timer)
			}
		}
	}
	for k := range h.c.timers {
		if name, ok := strings.CutPrefix(k, "suspect:"); ok && h.c.nodes[name] == nil {
			h.fail("suspicion timer for absent %s", name)
		}
	}
}

// token draws an emitted token, recent first, or a stale one.
func (h *fuzzHarness) token(in *fuzzInput, list []Token) Token {
	sel := int(in.next())
	if len(list) == 0 || sel%4 == 3 {
		if sel&4 == 0 && len(list) > 0 {
			t := list[(sel/8)%len(list)]
			t.Lifetime++
			return t
		}
		return Token{Lifetime: h.c.life, ID: 1<<40 | uint64(sel)}
	}
	return list[len(list)-1-(sel/4)%len(list)]
}

func address(name string, alt bool) netip.AddrPort {
	port := uint16(slices.Index(fuzzNames, name) + 1)
	if alt {
		port = 9
	}
	return identity(name, port).Address
}

func (h *fuzzHarness) name(in *fuzzInput) string { return fuzzNames[in.pick(len(fuzzNames))] }

func (h *fuzzHarness) identity(in *fuzzInput) wire.Identity {
	name := h.name(in)
	return wire.Identity{Name: name, Address: address(name, in.pick(4) == 3)}
}

func (h *fuzzHarness) incarnation(in *fuzzInput) uint64 {
	switch v := in.next(); v {
	case 255:
		return wire.MaxIncarnation
	case 254:
		return wire.MaxIncarnation - 1
	default:
		return uint64(v % 5)
	}
}

func (h *fuzzHarness) meta(in *fuzzInput) []byte {
	return [][]byte{nil, []byte("x"), []byte("y")}[in.pick(3)]
}

func (h *fuzzHarness) sequence(in *fuzzInput) uint64 {
	sel := int(in.next())
	if sel%2 == 0 && len(h.sequences) > 0 {
		return h.sequences[len(h.sequences)-1-(sel/2)%len(h.sequences)]
	}
	return uint64(sel)
}

func (h *fuzzHarness) member(in *fuzzInput) wire.Member {
	id := h.identity(in)
	m := wire.Member{Identity: id, Incarnation: h.incarnation(in)}
	m.Meta = h.meta(in)
	return m
}

func (h *fuzzHarness) message(in *fuzzInput) wire.Message {
	switch in.pick(msgCount) {
	case msgPing:
		return wire.Message{Ping: &wire.Ping{Sequence: h.sequence(in), Target: h.name(in), Source: h.identity(in)}}
	case msgIndirect:
		return wire.Message{Indirect: &wire.Indirect{Sequence: h.sequence(in), Target: h.identity(in), Source: h.identity(in)}}
	case msgAck:
		return wire.Message{Ack: &wire.Ack{Sequence: h.sequence(in)}}
	case msgNack:
		return wire.Message{Nack: &wire.Ack{Sequence: h.sequence(in)}}
	case msgAlive:
		m := h.member(in)
		return wire.Message{Alive: &m}
	case msgSuspect:
		return wire.Message{Suspect: &wire.Accusation{Node: h.name(in), Incarnation: h.incarnation(in), From: h.name(in)}}
	case msgDead:
		return wire.Message{Dead: &wire.Accusation{Node: h.name(in), Incarnation: h.incarnation(in), From: h.name(in)}}
	default:
		x := &wire.Exchange{}
		for range in.pick(4) {
			m := h.member(in)
			m.State = wire.State(in.pick(4))
			x.Members = append(x.Members, m)
		}
		return wire.Message{Exchange: x}
	}
}

func (h *fuzzHarness) messages(in *fuzzInput) []wire.Message {
	out := make([]wire.Message, 1+in.pick(3))
	for j := range out {
		out[j] = h.message(in)
	}
	return out
}

func (h *fuzzHarness) failure(in *fuzzInput) Failure {
	v := in.next()
	if v < 128 {
		return Success
	}
	return Failure(v % 6)
}

func (h *fuzzHarness) from(in *fuzzInput) netip.AddrPort {
	if sel := in.pick(5); sel < len(fuzzNames) {
		return address(fuzzNames[sel], false)
	}
	return netip.MustParseAddrPort("10.0.0.1:5")
}

func (h *fuzzHarness) liveTimers() []Timer {
	out := make([]Timer, 0, len(h.armed))
	for t := range h.armed {
		out = append(out, t)
	}
	slices.SortFunc(out, func(a, b Timer) int {
		return cmp.Or(cmp.Compare(h.armed[a], h.armed[b]), cmp.Compare(a.ID, b.ID))
	})
	return out
}

func (h *fuzzHarness) fire(in *fuzzInput) {
	sel := int(in.next())
	live := h.liveTimers()
	switch {
	case sel%4 < 2 && len(live) > 0:
		t := live[(sel/4)%len(live)]
		h.now = max(h.now, h.armed[t])
		h.step(Fired{Timer: t})
	case sel%4 == 2 && len(h.spent) > 0:
		h.step(Fired{Timer: h.spent[len(h.spent)-1-(sel/4)%len(h.spent)]})
	default:
		id := Token{Lifetime: h.c.life, ID: 1<<40 | uint64(sel)}
		if sel&1 == 1 {
			id.Lifetime++
		}
		h.step(Fired{Timer: Timer{Token: id, Generation: id.ID}})
	}
}

func (h *fuzzHarness) command(in *fuzzInput) {
	h.commands++
	cmd := h.commands
	switch in.pick(8) {
	case 0:
		h.step(Start{})
	case 1:
		h.step(Join{Command: cmd, Peer: h.identity(in)})
	case 2:
		h.step(Ping{Command: cmd, Peer: h.identity(in)})
	case 3:
		h.step(Probe{Peer: h.name(in)})
	case 4:
		h.step(Update{Command: cmd, Meta: h.meta(in)})
	case 5:
		h.step(Leave{Command: cmd})
	case 6:
		h.step(Shutdown{Command: cmd})
	default:
		h.step(CancelCommand{Command: uint64(in.pick(int(cmd) + 1))})
	}
}

func (h *fuzzHarness) stream(in *fuzzInput) {
	id := h.token(in, h.streams)
	switch in.pick(4) {
	case 0:
		h.step(Opened{ID: id, Failure: h.failure(in)})
	case 1:
		h.step(Written{ID: id, Failure: h.failure(in)})
	case 2:
		h.step(Closed{ID: id, Failure: h.failure(in)})
	default:
		h.step(StreamMessage{ID: id, Received: h.now, Messages: h.messages(in)})
	}
}

func (h *fuzzHarness) accept(in *fuzzInput) {
	h.accepts++
	id := Token{Lifetime: h.c.life, ID: 1<<63 | h.accepts}
	if in.pick(4) == 3 {
		id.Lifetime++
	}
	h.streams = append(h.streams, id)
	h.step(Accepted{ID: id, Peer: h.from(in)})
}

func (h *fuzzHarness) run(in *fuzzInput) {
	for in.more() {
		switch in.pick(opCount) {
		case opAdvance:
			h.now = h.now.Add(time.Duration(1+int(in.next())) * 50 * time.Millisecond)
		case opFire:
			h.fire(in)
		case opWork:
			h.step(Work{ID: h.token(in, h.defers)})
		case opDatagram:
			from := h.from(in)
			h.step(Datagram{From: from, Received: h.now, Messages: h.messages(in)})
		case opSent:
			h.step(Sent{ID: h.token(in, h.sends), Failure: h.failure(in)})
		case opStream:
			h.stream(in)
		case opAccept:
			h.accept(in)
		case opCommand:
			h.command(in)
		}
	}
}

// fuzzRecord encodes one of TestRecordRules' records about b as a datagram
// from c followed by the Work step that applies it.
func fuzzRecord(r ruleRecord) []byte {
	inc := byte(r.inc)
	from := map[string]byte{"c": 2, "d": 3, ruleSubject: 1}
	var msg []byte
	switch r.kind {
	case "alive":
		msg = []byte{msgAlive, 1, 0, inc, 0}
	case "suspect":
		msg = []byte{msgSuspect, 1, inc, from[r.from]}
	case "dead":
		msg = []byte{msgDead, 1, inc, from[r.from]}
	case "left":
		msg = []byte{msgDead, 1, inc, 1}
	}
	out := append([]byte{opDatagram, 2, 0}, msg...)
	return append(out, opWork, 0)
}

// fuzzSeeds are TestRecordRules' sequences and one input per event kind.
func fuzzSeeds() [][]byte {
	var out [][]byte
	for _, seq := range ruleSequences(3) {
		var b []byte
		for _, r := range seq {
			b = append(b, fuzzRecord(r)...)
		}
		out = append(out, b)
	}
	out = append(out,
		// The first armed timer, after 1 s.
		[]byte{opAdvance, 19, opFire, 0},
		// Spent and never-armed timers.
		[]byte{opFire, 2, opFire, 3, opFire, 7},
		// Stale and current work.
		[]byte{opWork, 3, opWork, 0},
		// From b: a ping for a, an ack and a nack.
		[]byte{opDatagram, 1, 2, msgPing, 0, 0, 1, 0, msgAck, 0, msgNack, 1},
		// From b: relay a ping to c.
		[]byte{opDatagram, 1, 0, msgIndirect, 0, 2, 0, 1, 0},
		// From c: an exchange holding b suspect, c dead and d left.
		[]byte{opDatagram, 2, 0, msgExchange, 3, 1, 0, 2, 0, 1, 2, 0, 2, 0, 2, 3, 0, 3, 0, 3},
		// Probe b; the send fails.
		[]byte{opCommand, 3, 1, opSent, 0, 200},
		// Join b: the stream opens and the request is written.
		[]byte{opCommand, 1, 1, 0, opStream, 0, 0, 0, opStream, 0, 1, 0},
		// b opens an exchange: a reads it, writes its own, then merges.
		[]byte{opAccept, 0, 1, opStream, 0, 3, 0, msgExchange, 1, 2, 0, 1, 0, 0, opStream, 0, 1, 0},
		// An explicit ping of b times out.
		[]byte{opCommand, 2, 1, 0, opAdvance, 1, opFire, 0},
		// Update, leave, shutdown, cancel.
		[]byte{opCommand, 4, 1, opCommand, 5, opCommand, 6, opCommand, 7, 1},
		// A repeated start.
		[]byte{opCommand, 0},
		// b suspects a; a refutes.
		[]byte{opDatagram, 1, 0, msgSuspect, 0, 1, 1, opWork, 0},
		// Cancel an explicit ping before it finishes.
		[]byte{opCommand, 2, 1, 0, opCommand, 7, 1},
		// Join b; the stream closes from the far side mid-write.
		[]byte{opCommand, 1, 1, 0, opStream, 0, 0, 0, opStream, 0, 2, 200, opStream, 0, 1, 0},
		// Nobody answers: forty timers fire in deadline order, so probes
		// fail, suspicions expire, and dead peers are reaped.
		slices.Repeat([]byte{opFire, 0}, 40),
	)
	return out
}

func FuzzStep(f *testing.F) {
	for _, s := range fuzzSeeds() {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		h := newFuzzHarness(t)
		h.run(&fuzzInput{b: data})
	})
}

// TestFuzzSeedsReachEveryEvent keeps the seed corpus honest: every event
// kind is delivered by at least one seed.
func TestFuzzSeedsReachEveryEvent(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range fuzzSeeds() {
		h := newFuzzHarness(t)
		h.events = nil
		h.run(&fuzzInput{b: s})
		for _, e := range h.events {
			seen[fmt.Sprintf("%T", e)] = true
		}
	}
	for _, kind := range []string{"core.Start", "core.Join", "core.Ping", "core.Probe", "core.Update", "core.Leave", "core.Shutdown", "core.CancelCommand",
		"core.Datagram", "core.Work", "core.Fired", "core.Sent", "core.Accepted", "core.Opened", "core.Written", "core.StreamMessage", "core.Closed"} {
		if !seen[kind] {
			t.Errorf("no seed delivers %s; saw %v", kind, seen)
		}
	}
}
