package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/broker"
	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

// tried is a cut and what came of it.
type tried struct {
	cut      broker.Cut
	outcome  *outcome
	findings []finding
}

// group holds the findings that have the same cause.
type group struct {
	finding
	first *tried
	cuts  []string
}

func groups(all []tried) []*group {
	var list []*group
	index := map[string]*group{}
	for i := range all {
		for _, f := range all[i].findings {
			key := f.Kind + f.Why
			if f.Kind == "RULE" || f.Kind == "STUCK" {
				key += f.What
			}
			g := index[key]
			if g == nil {
				g = &group{finding: f, first: &all[i]}
				index[key] = g
				list = append(list, g)
			}
			if text := describe(all[i].cut); len(g.cuts) == 0 || g.cuts[len(g.cuts)-1] != text {
				g.cuts = append(g.cuts, text)
			}
		}
	}
	return list
}

func (n *normalRun) summary() string {
	var parts []string
	if list := important(n.Accepted); len(list) > 0 {
		total, top := 0, byte(0)
		for m, count := range list {
			total += count
			top = max(top, m.QoS)
		}
		parts = append(parts, fmt.Sprintf("%s out (QoS %d)", plural(total, "message"), top))
	}
	if len(n.Send) > 0 {
		parts = append(parts, fmt.Sprintf("%s in (QoS %d)", plural(len(n.Send), "message"), n.Granted))
	}
	c := n.Connections[0]
	version, session := "3.1.1", "session kept"
	if c.Version == 5 {
		version = "5.0"
	}
	if c.Clean && c.Version == 4 {
		session = "clean session"
	} else if c.Clean {
		session = "clean start"
	}
	return fmt.Sprintf("Normal run: %s. MQTT %s, %s.", strings.Join(parts, ", "), version, session)
}

// write prints the report and returns the number of cuts with a finding.
func (n *normalRun) write(w io.Writer, all []tried, trace bool) int {
	bad, missed := 0, 0
	for _, t := range all {
		if len(t.findings) > 0 {
			bad++
		}
		if !t.outcome.CutDone {
			missed++
		}
	}
	for _, g := range groups(all) {
		fmt.Fprintf(w, "\n%-8s%s\n", g.Kind, g.What)
		more := ""
		if len(g.cuts) > 1 {
			more = fmt.Sprintf(", and the same after %s", plural(len(g.cuts)-1, "other cut"))
		}
		fmt.Fprintf(w, "  when  %s%s\n", g.cuts[0], more)
		fmt.Fprintf(w, "  why   %s\n", g.Why)
		if trace {
			for _, line := range traceLines(g.first.outcome.Events) {
				fmt.Fprintf(w, "        %s\n", line)
			}
		}
	}
	fmt.Fprintln(w)
	if missed > 0 {
		fmt.Fprintf(w, "%s did not happen, because the program sent fewer packets than in the normal run.\n", plural(missed, "cut"))
	}
	if bad == 0 {
		fmt.Fprintf(w, "No message was lost or doubled in %s.\n", plural(len(all)-missed, "cut"))
	} else {
		fmt.Fprintf(w, "%d of %s went wrong.\n", bad, plural(len(all)-missed, "cut"))
	}
	return bad
}

func packetText(p *packet.Packet) string {
	text := p.Type.String()
	if p.ID > 0 {
		text += fmt.Sprintf(" id %d", p.ID)
	}
	switch p.Type {
	case packet.Publish:
		text += fmt.Sprintf(" QoS %d", p.QoS)
		if p.Dup {
			text += " DUP"
		}
		text += " " + broker.Short(string(p.Payload))
	case packet.Connect:
		if p.Clean {
			text += " clean"
		}
	case packet.Connack:
		if !p.Clean {
			text += " session present"
		}
	}
	return text
}

func traceLines(events []broker.Event) []string {
	var lines []string
	for _, e := range events {
		switch {
		case e.Packet == nil:
			lines = append(lines, "---- "+e.Remark+" ----")
		case e.ToClient && e.Lost:
			lines = append(lines, "client  x <- broker  "+packetText(e.Packet)+"  (lost)")
		case e.ToClient:
			lines = append(lines, "client <--- broker  "+packetText(e.Packet))
		case e.Lost:
			lines = append(lines, "client -> x  broker  "+packetText(e.Packet)+"  (lost)")
		default:
			lines = append(lines, "client ---> broker  "+packetText(e.Packet))
		}
	}
	return lines
}

func (n *normalRun) json(all []tried) ([]byte, error) {
	type cut struct {
		Cut      string    `json:"cut"`
		Happened bool      `json:"happened"`
		Seconds  float64   `json:"seconds"`
		Findings []finding `json:"findings"`
		Trace    []string  `json:"trace,omitempty"`
	}
	report := struct {
		Summary string `json:"summary"`
		Cuts    []cut  `json:"cuts"`
	}{Summary: n.summary(), Cuts: []cut{}}
	for _, t := range all {
		c := cut{Cut: describe(t.cut), Happened: t.outcome.CutDone,
			Seconds: t.outcome.Took.Round(10 * time.Millisecond).Seconds(), Findings: t.findings}
		if c.Findings == nil {
			c.Findings = []finding{}
		} else {
			c.Trace = traceLines(t.outcome.Events)
		}
		report.Cuts = append(report.Cuts, c)
	}
	return json.MarshalIndent(report, "", "  ")
}
