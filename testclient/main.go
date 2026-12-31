// Command testclient is an MQTT client that can make known mistakes on purpose.
// The tests use it to show that each mistake is found.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"time"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

type pending struct {
	p        *packet.Packet
	order    int
	received bool // PUBREC seen, so PUBREL is next
}

type client struct {
	version byte
	clean   bool
	fault   string
	pubs    []*packet.Packet
	sub     packet.Filter
	expect  int

	conn     net.Conn
	next     int
	nextID   uint16
	pending  map[uint16]*pending
	incoming map[uint16]string
	shown    int
	started  bool
}

func main() {
	c := &client{pending: map[uint16]*pending{}, incoming: map[uint16]string{}}
	count := flag.Int("publish", 0, "number of messages to publish")
	qos := flag.Int("qos", 1, "QoS for publishing and subscribing")
	sub := flag.String("subscribe", "", "topic filter to subscribe to")
	version := flag.Int("mqtt", 4, "protocol version, 4 or 5")
	random := flag.Bool("random", false, "put the time in each payload")
	flag.BoolVar(&c.clean, "clean", false, "use a clean session")
	flag.IntVar(&c.expect, "expect", 0, "stop after this many received messages")
	flag.StringVar(&c.fault, "fault", "", "mistake to make")
	flag.Parse()
	c.version = byte(*version)
	c.sub = packet.Filter{Topic: *sub, QoS: byte(*qos)}
	for i := range *count {
		payload := fmt.Sprintf("%d.5", 21+i)
		if *random {
			payload = fmt.Sprintf("%d.5 at %d", 21+i, time.Now().UnixNano())
		}
		c.pubs = append(c.pubs, &packet.Packet{Type: packet.Publish, Topic: "home/temperature", QoS: byte(*qos), Payload: []byte(payload)})
	}
	for first := true; ; first = false {
		if !first && c.fault == "no-reconnect" {
			fmt.Println("connection lost")
			os.Exit(1)
		}
		if c.run(first) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *client) write(p *packet.Packet) { c.conn.Write(packet.Append(nil, p, c.version)) }

// run works until the connection breaks (false) or everything is done (true).
func (c *client) run(first bool) bool {
	conn, err := net.Dial("tcp", os.Getenv("MQTT_HOST")+":"+os.Getenv("MQTT_PORT"))
	if err != nil {
		return false
	}
	defer conn.Close()
	c.conn = conn
	r := bufio.NewReader(conn)
	hello := &packet.Packet{Type: packet.Connect, Version: c.version, ClientID: "testclient", Clean: c.clean}
	if !c.clean {
		hello.Expiry = 3600
	}
	if c.fault == "clean-start" { // asks for a long session and throws it away at each connect
		hello.Clean = true
	}
	c.write(hello)
	ack, err := packet.Read(r, c.version)
	if err != nil {
		return false
	}
	resumed := !ack.Clean
	// A resumed session is not enough: the broker may never have seen SUBSCRIBE.
	subscribe := !resumed || (!c.started && c.fault != "trust-session")
	if c.sub.Topic != "" && subscribe && (first || !c.started || c.fault != "no-resubscribe") {
		c.nextID++
		c.write(&packet.Packet{Type: packet.Subscribe, ID: c.nextID, Filters: []packet.Filter{c.sub}})
	}
	if !resumed || c.fault == "lose-on-reconnect" {
		c.incoming = map[uint16]string{}
	}
	c.resend()
	if !first && c.fault == "drop-queue" {
		c.next = len(c.pubs)
	}
	c.fill()
	for !c.finished() {
		p, err := packet.Read(r, c.version)
		if err != nil {
			return false
		}
		c.handle(p)
		c.fill()
	}
	c.write(&packet.Packet{Type: packet.Disconnect})
	return true
}

func (c *client) finished() bool {
	return c.next == len(c.pubs) && len(c.pending) == 0 && c.shown >= c.expect && len(c.incoming) == 0 &&
		(c.sub.Topic == "" || c.expect > 0)
}

// fill keeps up to three messages on their way.
func (c *client) fill() {
	for c.next < len(c.pubs) && len(c.pending) < 3 {
		c.send(c.pubs[c.next])
		c.next++
	}
}

func (c *client) send(p *packet.Packet) {
	c.nextID++
	p.ID = c.nextID
	c.pending[p.ID] = &pending{p: p, order: c.next}
	c.write(p)
}

func (c *client) resend() {
	var old []*pending
	for _, o := range c.pending {
		old = append(old, o)
	}
	sort.Slice(old, func(i, j int) bool { return (old[i].order < old[j].order) != (c.fault == "reverse") })
	switch c.fault {
	case "forget":
		c.pending = map[uint16]*pending{}
		return
	case "new-id":
		c.pending = map[uint16]*pending{}
		for _, o := range old {
			copied := *o.p
			c.send(&copied)
		}
		return
	}
	for _, o := range old {
		if o.received && c.fault != "publish-again" {
			c.write(&packet.Packet{Type: packet.Pubrel, ID: o.p.ID})
			continue
		}
		again := *o.p
		again.Dup = c.fault != "no-dup"
		c.write(&again)
	}
}

func (c *client) show(payload string) {
	fmt.Println("got", payload)
	c.shown++
}

func (c *client) handle(p *packet.Packet) {
	switch p.Type {
	case packet.Suback:
		c.started = true
	case packet.Puback, packet.Pubcomp:
		delete(c.pending, p.ID)
	case packet.Pubrec:
		if o := c.pending[p.ID]; o != nil {
			o.received = true
		}
		c.write(&packet.Packet{Type: packet.Pubrel, ID: p.ID})
	case packet.Publish:
		switch p.QoS {
		case 0:
			c.show(string(p.Payload))
		case 1:
			if c.fault != "ignore-dup" || !p.Dup {
				c.show(string(p.Payload))
			}
			c.write(&packet.Packet{Type: packet.Puback, ID: p.ID})
		case 2:
			if c.fault == "show-twice" {
				c.show(string(p.Payload))
			}
			c.incoming[p.ID] = string(p.Payload)
			c.write(&packet.Packet{Type: packet.Pubrec, ID: p.ID})
		}
	case packet.Pubrel:
		payload, known := c.incoming[p.ID]
		if known && c.fault != "show-twice" {
			c.show(payload)
		}
		delete(c.incoming, p.ID)
		if known || c.fault != "no-pubcomp" {
			c.write(&packet.Packet{Type: packet.Pubcomp, ID: p.ID})
		}
	}
}
