package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/broker"
	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

// finding is one thing that went wrong after a cut.
type finding struct {
	Kind string `json:"kind"` // LOST, TWICE, STUCK, OFFLINE or RULE
	What string `json:"what"`
	Why  string `json:"why"`
}

// normalRun is what the program does without a cut.
type normalRun struct {
	*outcome
	// repeats is set when two normal runs published the same messages.
	repeats bool
}

func important(list []broker.Message) map[broker.Message]int {
	counts := map[broker.Message]int{}
	for _, m := range list {
		if m.QoS > 0 {
			counts[m]++
		}
	}
	return counts
}

func sameMessages(a, b *outcome) bool {
	x, y := important(a.Accepted), important(b.Accepted)
	if len(x) != len(y) || a.Exited != b.Exited {
		return false
	}
	for m, n := range x {
		if y[m] != n {
			return false
		}
	}
	return true
}

// expected returns how often each message has to arrive.
func (n *normalRun) expected(seen []broker.Message) map[broker.Message]int {
	want := important(seen)
	for m := range want {
		want[m] = 1
	}
	if n.repeats {
		want = important(n.Accepted)
	}
	return want
}

// ready reports whether all messages of the program have arrived.
func (n *normalRun) ready(accepted, seen []broker.Message) bool {
	got := important(accepted)
	for m, want := range n.expected(seen) {
		if got[m] < want {
			return false
		}
	}
	return true
}

// points lists the places to cut: each packet of the client that matters for delivery,
// once lost on its way and once received while the reply is lost.
func (n *normalRun) points() []broker.Cut {
	counts := map[packet.Type]int{}
	var cuts []broker.Cut
	for _, e := range n.Events {
		if e.Packet == nil || e.ToClient {
			continue
		}
		t := e.Packet.Type
		switch t {
		case packet.Publish, packet.Puback, packet.Pubrec, packet.Pubrel, packet.Pubcomp, packet.Subscribe:
			counts[t]++
			if t == packet.Publish && e.Packet.QoS == 0 {
				continue
			}
			cuts = append(cuts, broker.Cut{Type: t, Nth: counts[t], Lost: true}, broker.Cut{Type: t, Nth: counts[t]})
		}
	}
	if n.Granted > 0 {
		for i := range n.Send {
			cuts = append(cuts, broker.Cut{Type: packet.Publish, Nth: i + 1, Lost: true, Sent: true})
		}
	}
	if len(n.Send) > 1 {
		restart := broker.Cut{Type: packet.Publish, Nth: 1, Forget: true, Sent: true}
		switch n.Granted {
		case 1:
			restart = broker.Cut{Type: packet.Puback, Nth: 1, Forget: true}
		case 2:
			restart = broker.Cut{Type: packet.Pubcomp, Nth: 1, Forget: true}
		}
		cuts = append(cuts, restart)
	}
	return cuts
}

// spread keeps at most limit cuts, evenly spread, and always the last one.
func spread(cuts []broker.Cut, limit int) []broker.Cut {
	if limit <= 0 || len(cuts) <= limit {
		return cuts
	}
	if limit == 1 {
		return cuts[:1]
	}
	kept := make([]broker.Cut, limit)
	for i := range kept {
		kept[i] = cuts[i*(len(cuts)-1)/(limit-1)]
	}
	return kept
}

// describe puts a cut in words.
func describe(k broker.Cut) string {
	switch {
	case k.Sent && k.Lost:
		return fmt.Sprintf("%s %d to the client was lost", k.Type, k.Nth)
	case k.Sent:
		return fmt.Sprintf("the broker restarted after %s %d to the client", k.Type, k.Nth)
	case k.Forget:
		return fmt.Sprintf("the broker restarted after %s %d", k.Type, k.Nth)
	case k.Lost:
		return fmt.Sprintf("%s %d was lost", k.Type, k.Nth)
	}
	reply := map[packet.Type]packet.Type{packet.Publish: packet.Puback, packet.Pubrec: packet.Pubrel,
		packet.Pubrel: packet.Pubcomp, packet.Subscribe: packet.Suback}[k.Type]
	if reply == 0 {
		return fmt.Sprintf("the connection broke after %s %d", k.Type, k.Nth)
	}
	if k.Type == packet.Publish {
		return fmt.Sprintf("the answer to %s %d was lost", k.Type, k.Nth)
	}
	return fmt.Sprintf("the %s for %s %d was lost", reply, k.Type, k.Nth)
}

// judge compares a run with a cut with the normal run.
func (n *normalRun) judge(c *config, k broker.Cut, o *outcome) []finding {
	if !o.CutDone {
		return nil
	}
	var found []finding
	add := func(kind, what, why string) { found = append(found, finding{kind, what, why}) }

	last := o.Connections[len(o.Connections)-1]
	back, twice := "", "" // why a message may be missing or doubled after the reconnect
	switch {
	case !o.Reconnected && o.Exited:
		back = fmt.Sprintf("the program ended (exit code %d) and did not connect again", o.ExitCode)
	case !o.Reconnected:
		back = fmt.Sprintf("the client did not connect again within %s", c.wait)
	case last.ClientID != o.Connections[0].ClientID || last.ClientID == "":
		back = "the client came back with another client ID, so the broker did not know its session. Use a fixed client ID"
		twice = "the client came back with another client ID, so the broker could not see that it is the same message. Use a fixed client ID"
	case last.Clean:
		back = "the client came back with a clean session, so messages on their way were forgotten. Keep the session to avoid this"
		twice = "the client came back with a clean session, so the broker could not see that it is the same message. Keep the session to avoid this"
	}

	missing := false
	got, want := important(o.Accepted), n.expected(o.Seen)
	for _, m := range sorted(want) {
		if got[m] >= want[m] {
			continue
		}
		missing = true
		why := back
		if why == "" {
			why = "the session was resumed, but the client did not send the message again (MQTT section 4.4)"
			if !slices.Contains(o.Seen, m) {
				why = "the client never sent it after the reconnect"
			}
		}
		add("LOST", fmt.Sprintf("%s (QoS %d) never reached the broker", name(m), m.QoS), why)
	}
	for _, m := range sorted(got) {
		if m.QoS < 2 || want[m] == 0 || got[m] <= want[m] {
			continue
		}
		why := twice
		if why == "" {
			why = "the client sent it again as a new message, not as the one that was on its way (MQTT section 4.4)"
		}
		add("TWICE", fmt.Sprintf("%s (QoS 2) reached the broker %d times", name(m), got[m]), why)
	}

	never := 0 // messages that had no subscription to go to
	for i, shown := range o.Shown {
		text := broker.Short(c.messages()[i].Payload)
		if shown == 0 {
			missing = true
			switch {
			case o.Send[i] == broker.Waiting:
				never++
			case o.Send[i] == broker.Dropped && k.Forget, n.Granted == 0 && k.Sent && i == k.Nth-1:
				// Nobody promised this one.
			case o.Send[i] == broker.Confirmed && n.Granted > 0:
				add("LOST", fmt.Sprintf("%s (QoS %d) was not shown by the program", text, n.Granted),
					"the client confirmed it to the broker, so the broker will not send it again")
			case o.Send[i] == broker.Dropped && back == "":
				add("LOST", fmt.Sprintf("%s (QoS %d) was not shown by the program", text, n.Granted), "the session ended before the client confirmed it")
			case n.Granted > 0:
				why := back
				if o.Reconnected && o.Exited {
					why = "the program ended before this message came"
				} else if why == "" {
					why = "the broker sent it again, but the client never confirmed or showed it"
				}
				add("LOST", fmt.Sprintf("%s (QoS %d) was not shown by the program", text, n.Granted), why)
			}
		}
		if n.Granted == 2 && shown > n.Shown[i] && shown > 0 {
			add("TWICE", fmt.Sprintf("%s (QoS 2) was shown %d times", text, shown),
				"the client did not recognise a message that the broker sent again (MQTT section 4.3.3)")
		}
	}
	if never > 0 {
		why := back
		if o.Reconnected {
			why = "the client connected again but did not subscribe again"
		}
		add("LOST", plural(never, "message")+" after the cut had no subscriber", why)
	}

	if !o.Reconnected && !missing && !(o.Exited && o.ExitCode == 0) {
		add("OFFLINE", "the program did not come back", back)
	}
	for _, u := range o.Unfinished {
		add("STUCK", u, "the exchange stays open, so the packet ID and a place in the queue are blocked (MQTT section 4.3.3)")
	}
	for _, r := range o.Rules {
		add("RULE", r.Text, "MQTT section "+r.Section)
	}
	return found
}

func name(m broker.Message) string { return m.Topic + " " + broker.Short(m.Payload) }

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}

func sorted(counts map[broker.Message]int) []broker.Message {
	list := make([]broker.Message, 0, len(counts))
	for m := range counts {
		list = append(list, m)
	}
	slices.SortFunc(list, func(a, b broker.Message) int {
		return strings.Compare(a.Topic+"\x00"+a.Payload, b.Topic+"\x00"+b.Payload)
	})
	return list
}
