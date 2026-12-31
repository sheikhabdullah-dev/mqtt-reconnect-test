package main

import (
	"fmt"
	"html"
	"strings"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

const (
	left  = 150
	right = 650
	step  = 34
)

// drawing shows the packets of a run as arrows between the client and the broker.
func drawing(g *group) []byte {
	var b strings.Builder
	y := 118
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	for _, e := range g.first.outcome.Events {
		if e.Packet == nil {
			line(`<line x1="60" y1="%d" x2="740" y2="%d" stroke="#cf222e" stroke-width="2" stroke-dasharray="6 5"/>`, y, y)
			line(`<text x="400" y="%d" class="cut">%s</text>`, y-6, html.EscapeString(e.Remark))
			y += step
			continue
		}
		from, to, color := left, right, "#0969da"
		if e.ToClient {
			from, to, color = right, left, "#57606a"
		}
		if e.Lost {
			color = "#cf222e"
			to = from + (to-from)*3/5
			line(`<path d="M%d %d l12 12 m0 -12 l-12 12" stroke="%s" stroke-width="3"/>`, to-6, y-6, color)
		} else if e.Packet.Type == packet.Publish && e.Packet.Dup {
			color = "#9a6700"
		}
		tip := 8
		if from > to {
			tip = -8
		}
		line(`<line x1="%d" y1="%d" x2="%d" y2="%d" stroke="%s" stroke-width="2"/>`, from, y, to, y, color)
		line(`<path d="M%d %d l%d -5 v10 z" fill="%s"/>`, to, y, -tip, color)
		line(`<text x="%d" y="%d" class="msg" fill="%s">%s</text>`, 400, y-6, color, html.EscapeString(packetText(e.Packet)))
		y += step
	}
	body := b.String()
	var s strings.Builder
	fmt.Fprintf(&s, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 %d" font-family="ui-sans-serif, system-ui, sans-serif" font-size="14">
<style>.msg{text-anchor:middle;font-size:13px}.cut{text-anchor:middle;font-weight:600;fill:#cf222e}.lane{text-anchor:middle;font-weight:600;fill:#24292f}</style>
<rect width="800" height="%d" rx="10" fill="#ffffff" stroke="#d0d7de"/>
<text x="24" y="30" font-weight="700" fill="#cf222e">%s</text><text x="24" y="50" fill="#24292f">%s</text>
<text x="%d" y="84" class="lane">client</text><text x="%d" y="84" class="lane">broker</text>
<path d="M%d 92 V%d M%d 92 V%d" stroke="#d0d7de" stroke-width="2"/>
`, y+30, y+30, html.EscapeString(g.Kind+": "+g.What), html.EscapeString("when "+g.cuts[0]), left, right, left, y, right, y)
	s.WriteString(body)
	fmt.Fprintf(&s, "<text x=\"24\" y=\"%d\" font-size=\"12\" fill=\"#57606a\">%s</text>\n</svg>\n", y+16, html.EscapeString(g.Why))
	return []byte(s.String())
}
