// Package broker is a small MQTT broker that cuts the connection at one exact packet
// and records what the client does before and after.
package broker

import (
	"bufio"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/sheikhabdullah-dev/mqtt-reconnect-test/packet"
)

// Cut says where the connection breaks.
type Cut struct {
	Type packet.Type
	Nth  int
	// Lost means that the packet did not arrive. Otherwise it arrived, but the reply is lost.
	Lost bool
	// Forget means that the broker also loses the session, as after a restart.
	Forget bool
	// Sent counts packets that the broker sends. Otherwise packets of the client count.
	Sent bool
}

// Message is an application message.
type Message struct {
	Topic   string
	Payload string
	QoS     byte
}

// Event is one packet, or a remark, in the order in which the broker saw it.
type Event struct {
	Conn     int
	ToClient bool
	Packet   *packet.Packet
	Lost     bool
	Remark   string
}

// SendState says how far a message to the client got.
type SendState int

const (
	Waiting   SendState = iota // no subscription for it
	Sent                       // on its way
	Confirmed                  // the client confirmed it, or it was sent with QoS 0
	Dropped                    // the session ended while the message was on its way
)

// Rule is a rule of the MQTT standard that the client broke.
type Rule struct {
	Text    string
	Section string
}

// Connection is what the client asked for in CONNECT.
type Connection struct {
	ClientID string
	Version  byte
	Clean    bool
	Resumed  bool
}

// Result is everything that the broker saw.
type Result struct {
	Events      []Event
	Connections []Connection
	// Accepted holds each message from the client that a real broker would pass on.
	Accepted []Message
	// Seen holds each message with QoS 1 or 2 that the client sent at least once.
	Seen []Message
	Send []SendState
	// Granted is the QoS at which the messages to the client were sent.
	Granted    byte
	Subscribed bool
	Rules      []Rule
	Unfinished []string
	CutDone    bool
	Reconnects int
	ClosedOK   bool // the client ended with DISCONNECT
}

type delivery struct {
	msg      Message
	send     int // index in Broker.send, or -1
	id       uint16
	received bool // PUBREC seen
}

type outgoing struct {
	msg      Message
	order    int
	released bool // PUBREL seen
}

type session struct {
	clientID string
	keep     bool
	subs     map[string]byte
	incoming map[uint16]bool // QoS 2 messages that wait for PUBREL
	queue    []*delivery
	flight   *delivery
	nextID   uint16
	conn     *conn

	// What the client has sent and not finished, seen from the client's side.
	out       map[uint16]*outgoing
	lastOrder int
}

type conn struct {
	net     net.Conn
	number  int
	version byte
	resumed bool
	closed  bool
	cut     bool // nothing gets through any more, and the connection closes in a moment
}

// Broker serves one run.
type Broker struct {
	ln   net.Listener
	send []Message
	cut  *Cut

	mu       sync.Mutex
	sessions map[string]*session
	counts   map[packet.Type]int
	sent     map[packet.Type]int
	next     int // next message of send
	orders   int
	last     time.Time
	cutAt    time.Time
	res      Result
	done     bool
	wg       sync.WaitGroup
}

// Listen starts a broker on addr. It sends the messages one by one once the client subscribes.
func Listen(addr string, send []Message, cut *Cut) (*Broker, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	b := &Broker{ln: ln, send: send, cut: cut, sessions: map[string]*session{},
		counts: map[packet.Type]int{}, sent: map[packet.Type]int{}, last: time.Now()}
	b.res.Send = make([]SendState, len(send))
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for number := 1; ; number++ {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			b.wg.Add(1)
			go func() {
				defer b.wg.Done()
				b.serve(&conn{net: c, number: number})
			}()
		}
	}()
	return b, nil
}

// Port returns the TCP port.
func (b *Broker) Port() int { return b.ln.Addr().(*net.TCPAddr).Port }

// Status is a quick look at a run that is going on.
type Status struct {
	Connected  bool // at least one connection was made
	Reconnects int
	CutAt      time.Time
	Quiet      time.Duration // since the last packet other than a ping
	Open       bool          // an exchange has not finished
	SendDone   bool
	Accepted   int
	Live       bool // a client is connected now
}

// Status looks at the run.
func (b *Broker) Status() Status {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := Status{Connected: len(b.res.Connections) > 0, Reconnects: b.res.Reconnects, CutAt: b.cutAt,
		Quiet: time.Since(b.last), Accepted: len(b.res.Accepted), SendDone: true}
	for _, sess := range b.sessions {
		if sess.conn != nil {
			s.Live = true
		}
		if sess.flight != nil || len(sess.queue) > 0 || len(sess.out) > 0 {
			s.Open = true
		}
	}
	for _, state := range b.res.Send {
		if state == Waiting || state == Sent {
			s.SendDone = false
		}
	}
	return s
}

// Snapshot returns a copy of the accepted and seen messages so far.
func (b *Broker) Snapshot() (accepted, seen []Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Message(nil), b.res.Accepted...), append([]Message(nil), b.res.Seen...)
}

// Close ends the run and returns what happened.
func (b *Broker) Close() Result {
	b.mu.Lock()
	b.done = true
	b.ln.Close()
	for _, s := range b.sessions {
		if s.conn != nil {
			s.conn.net.Close()
		}
		b.unfinished(s)
	}
	b.mu.Unlock()
	b.wg.Wait()
	return b.res
}

func (b *Broker) unfinished(s *session) {
	if d := s.flight; d != nil && s.conn != nil {
		if d.received {
			b.res.Unfinished = append(b.res.Unfinished, "the client never answered PUBREL with PUBCOMP")
		} else {
			b.res.Unfinished = append(b.res.Unfinished, "the client never confirmed "+quote(d.msg))
		}
	}
	for id := range s.incoming {
		if o := s.out[id]; o != nil && s.conn != nil {
			b.res.Unfinished = append(b.res.Unfinished, "the client never sent PUBREL for "+quote(o.msg))
		}
	}
}

func quote(m Message) string { return m.Topic + " " + Short(m.Payload) }

// Short makes a payload fit in a line.
func Short(payload string) string {
	clean := strings.Map(func(r rune) rune {
		if r < ' ' || r == '\uFFFD' {
			return '.'
		}
		return r
	}, payload)
	if r := []rune(clean); len(r) > 40 {
		clean = string(r[:37]) + "..."
	}
	return `"` + clean + `"`
}

func (b *Broker) serve(c *conn) {
	defer c.net.Close()
	r := bufio.NewReader(c.net)
	c.net.SetReadDeadline(time.Now().Add(10 * time.Second))
	p, err := packet.Read(r, 0)
	if err != nil || p.Type != packet.Connect {
		b.remark(c, "a connection did not start with a valid CONNECT")
		return
	}
	c.net.SetReadDeadline(time.Time{})
	s := b.open(c, p)
	if s == nil {
		return
	}
	for {
		p, err := packet.Read(r, c.version)
		b.mu.Lock()
		if err == nil && c.cut && !b.done {
			// The client sent this before it could notice the cut.
			if p.Type != packet.Pingreq {
				b.log(c, false, p)
				b.res.Events[len(b.res.Events)-1].Lost = true
				b.watch(s, c, p)
			}
			b.mu.Unlock()
			continue
		}
		if err != nil || c.closed || b.done || !b.handle(s, c, p) {
			b.hangup(s, c)
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()
	}
}

func (b *Broker) remark(c *conn, text string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.done {
		b.res.Events = append(b.res.Events, Event{Conn: c.number, Remark: text})
	}
}

// open answers CONNECT and continues what the session left unfinished.
func (b *Broker) open(c *conn, p *packet.Packet) *session {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done {
		return nil
	}
	b.last = time.Now()
	b.log(c, false, p)
	c.version = p.Version
	id := p.ClientID
	if id == "" { // the server picks an ID, so nothing can be resumed
		id = c.net.RemoteAddr().String()
	}
	old := b.sessions[id]
	if old != nil && old.conn != nil {
		old.conn.closed = true
		old.conn.net.Close()
		b.drop(old)
		old = b.sessions[id]
	}
	s := old
	if s == nil || p.Clean {
		if s != nil {
			b.end(s)
		}
		s = &session{clientID: id, subs: map[string]byte{}, incoming: map[uint16]bool{}, out: map[uint16]*outgoing{}}
		b.sessions[id] = s
	} else {
		c.resumed = true
	}
	s.keep = !p.Clean
	if p.Version == 5 {
		s.keep = p.Expiry > 0
	}
	s.conn, s.lastOrder = c, 0
	b.res.Connections = append(b.res.Connections,
		Connection{ClientID: p.ClientID, Version: p.Version, Clean: p.Clean, Resumed: c.resumed})
	if !b.cutAt.IsZero() {
		b.res.Reconnects++
	}
	b.write(c, &packet.Packet{Type: packet.Connack, Clean: !c.resumed})
	if d := s.flight; d != nil {
		if d.received {
			b.write(c, &packet.Packet{Type: packet.Pubrel, ID: d.id})
		} else {
			b.publish(s, d, true)
		}
	}
	b.advance()
	return s
}

func (b *Broker) log(c *conn, toClient bool, p *packet.Packet) {
	b.res.Events = append(b.res.Events, Event{Conn: c.number, ToClient: toClient, Packet: p})
}

func (b *Broker) write(c *conn, p *packet.Packet) {
	if c == nil || c.closed || c.cut {
		return
	}
	b.log(c, true, p)
	b.sent[p.Type]++
	k := b.cut
	hit := k != nil && k.Sent && b.cutAt.IsZero() && p.Type == k.Type && b.sent[p.Type] == k.Nth
	if hit && k.Lost {
		b.res.Events[len(b.res.Events)-1].Lost = true
		b.breakLine(c)
		return
	}
	c.net.SetWriteDeadline(time.Now().Add(5 * time.Second))
	c.net.Write(packet.Append(nil, p, c.version)) // a failed write shows up as a failed read
	b.last = time.Now()
	if hit {
		b.breakLine(c)
	}
}

// drain is how long packets that the client has already sent are read after a cut.
const drain = 60 * time.Millisecond

// breakLine cuts the connection. The reader closes it.
func (b *Broker) breakLine(c *conn) {
	b.cutAt = time.Now()
	b.res.CutDone = true
	c.cut = true
	c.net.SetReadDeadline(b.cutAt.Add(drain))
}

// hangup keeps or ends the session after its connection has closed.
func (b *Broker) hangup(s *session, c *conn) {
	c.closed = true
	c.net.Close()
	if c.cut {
		remark := "connection cut"
		if b.cut.Forget {
			remark = "connection cut, and the broker forgets the session"
		}
		b.res.Events = append(b.res.Events, Event{Conn: c.number, Remark: remark})
	}
	if s.conn != c {
		return
	}
	b.drop(s)
}

func (b *Broker) drop(s *session) {
	s.conn = nil
	forget := b.cut != nil && b.cut.Forget && b.res.CutDone && b.res.Reconnects == 0
	if !s.keep || forget {
		b.end(s)
	}
}

// end forgets a session and the messages that were on their way to it.
func (b *Broker) end(s *session) {
	for _, d := range append(s.queue, s.flight) {
		if d != nil && d.send >= 0 {
			b.res.Send[d.send] = Dropped
		}
	}
	s.queue, s.flight, s.subs = nil, nil, map[string]byte{}
	if b.sessions[s.clientID] == s {
		delete(b.sessions, s.clientID)
	}
}

// handle works on a packet from the client. It returns false when the connection ends.
func (b *Broker) handle(s *session, c *conn, p *packet.Packet) bool {
	if p.Type == packet.Pingreq {
		c.net.SetWriteDeadline(time.Now().Add(5 * time.Second))
		c.net.Write(packet.Append(nil, &packet.Packet{Type: packet.Pingresp}, c.version))
		return true
	}
	b.last = time.Now()
	b.log(c, false, p)
	b.watch(s, c, p)
	b.counts[p.Type]++
	k := b.cut
	hit := k != nil && !k.Sent && b.cutAt.IsZero() && p.Type == k.Type && b.counts[p.Type] == k.Nth
	if hit && k.Lost {
		b.res.Events[len(b.res.Events)-1].Lost = true
		b.breakLine(c)
		return true
	}
	reply, ok := b.apply(s, p)
	if hit {
		b.breakLine(c)
		b.advance()
		return ok
	}
	if reply != nil {
		b.write(c, reply)
		b.finish(s, reply)
	}
	b.advance()
	return ok
}

// apply changes the session and returns the reply.
func (b *Broker) apply(s *session, p *packet.Packet) (reply *packet.Packet, ok bool) {
	switch p.Type {
	case packet.Publish:
		m := Message{p.Topic, string(p.Payload), p.QoS}
		if p.QoS < 2 || !s.incoming[p.ID] {
			b.res.Accepted = append(b.res.Accepted, m)
			b.route(m, -1)
		}
		switch p.QoS {
		case 1:
			reply = &packet.Packet{Type: packet.Puback, ID: p.ID}
		case 2:
			s.incoming[p.ID] = true
			reply = &packet.Packet{Type: packet.Pubrec, ID: p.ID}
		}
	case packet.Pubrel:
		delete(s.incoming, p.ID)
		reply = &packet.Packet{Type: packet.Pubcomp, ID: p.ID}
	case packet.Puback, packet.Pubcomp:
		if d := s.flight; d != nil && d.id == p.ID {
			b.confirm(s)
		}
	case packet.Pubrec:
		if d := s.flight; d != nil && d.id == p.ID {
			if p.Reason >= 0x80 {
				b.confirm(s)
				return nil, true
			}
			d.received = true
		}
		reply = &packet.Packet{Type: packet.Pubrel, ID: p.ID}
	case packet.Subscribe:
		for _, f := range p.Filters {
			s.subs[f.Topic] = f.QoS
		}
		reply = &packet.Packet{Type: packet.Suback, ID: p.ID, Filters: p.Filters}
	case packet.Unsubscribe:
		for _, f := range p.Filters {
			delete(s.subs, f.Topic)
		}
		reply = &packet.Packet{Type: packet.Unsuback, ID: p.ID, Filters: p.Filters}
	case packet.Disconnect:
		b.res.ClosedOK = true
		return nil, false
	default:
		return nil, false // the client must not send any other packet
	}
	return reply, true
}

func (b *Broker) confirm(s *session) {
	if s.flight.send >= 0 {
		b.res.Send[s.flight.send] = Confirmed
	}
	s.flight = nil
}

// route puts a message in the queue of each session that subscribed to it.
func (b *Broker) route(m Message, send int) bool {
	found := false
	for _, s := range b.sessions {
		qos, match := byte(0), false
		for filter, q := range s.subs {
			if Match(filter, m.Topic) {
				qos, match = max(qos, q), true
			}
		}
		if !match || (found && send >= 0) { // a test message goes to one client
			continue
		}
		found = true
		out := m
		out.QoS = min(m.QoS, qos)
		s.queue = append(s.queue, &delivery{msg: out, send: send})
		if send >= 0 {
			b.res.Send[send] = Sent
			b.res.Granted = out.QoS
			b.res.Subscribed = true
		}
	}
	return found
}

// advance sends what can be sent now. Each client gets one message at a time.
func (b *Broker) advance() {
	for {
		if b.next < len(b.send) && (b.next == 0 || b.res.Send[b.next-1] > Sent) && b.route(b.send[b.next], b.next) {
			b.next++
		}
		moved := false
		for _, s := range b.sessions {
			if s.conn == nil || s.conn.closed || s.conn.cut || s.flight != nil || len(s.queue) == 0 {
				continue
			}
			d := s.queue[0]
			s.queue = s.queue[1:]
			if d.msg.QoS > 0 {
				s.nextID++
				d.id = s.nextID
				s.flight = d
			}
			b.publish(s, d, false)
			if d.msg.QoS == 0 && d.send >= 0 {
				b.res.Send[d.send] = Confirmed
			}
			moved = true
		}
		if !moved {
			return
		}
	}
}

func (b *Broker) publish(s *session, d *delivery, dup bool) {
	b.write(s.conn, &packet.Packet{Type: packet.Publish, ID: d.id, Topic: d.msg.Topic,
		Payload: []byte(d.msg.Payload), QoS: d.msg.QoS, Dup: dup})
}

// watch checks what the client sends again after a cut.
func (b *Broker) watch(s *session, c *conn, p *packet.Packet) {
	switch p.Type {
	case packet.Publish:
		if p.QoS == 0 {
			return
		}
		m := Message{p.Topic, string(p.Payload), p.QoS}
		o := s.out[p.ID]
		if o == nil {
			b.orders++
			s.out[p.ID] = &outgoing{msg: m, order: b.orders}
			b.res.Seen = append(b.res.Seen, m)
			return
		}
		if o.msg != m {
			b.rule("a new message uses a packet ID that is still in use", "2.2.1")
			b.orders++
			s.out[p.ID] = &outgoing{msg: m, order: b.orders}
			b.res.Seen = append(b.res.Seen, m)
			return
		}
		if o.released {
			b.rule("PUBLISH is sent again after its PUBREL", "4.3.3")
		} else if !p.Dup {
			b.rule("PUBLISH is sent again without the DUP flag", "3.3.1")
		}
		if o.order < s.lastOrder {
			b.rule("messages are sent again in a different order", "4.6")
		}
		s.lastOrder = o.order
	case packet.Pubrel:
		if o := s.out[p.ID]; o != nil {
			o.released = true
		}
	}
}

func (b *Broker) rule(text, section string) {
	for _, r := range b.res.Rules {
		if r.Text == text {
			return
		}
	}
	b.res.Rules = append(b.res.Rules, Rule{text, section})
}

// finish forgets an exchange that the reply completes for the client.
func (b *Broker) finish(s *session, reply *packet.Packet) {
	if reply.Type == packet.Puback || reply.Type == packet.Pubcomp {
		delete(s.out, reply.ID)
	}
}

// Match reports whether a topic filter covers a topic.
func Match(filter, topic string) bool {
	if rest, ok := strings.CutPrefix(filter, "$share/"); ok {
		_, filter, _ = strings.Cut(rest, "/")
	}
	f, t := strings.Split(filter, "/"), strings.Split(topic, "/")
	if strings.HasPrefix(topic, "$") && (f[0] == "#" || f[0] == "+") {
		return false
	}
	for i, part := range f {
		if part == "#" {
			return true
		}
		if i >= len(t) || (part != "+" && part != t[i]) {
			return false
		}
	}
	return len(f) == len(t)
}
