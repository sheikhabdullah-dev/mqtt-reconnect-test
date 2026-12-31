// Package packet reads and writes the MQTT 3.1.1 and 5.0 packets that the test needs.
package packet

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Type is the MQTT control packet type.
type Type byte

const (
	Connect     Type = 1
	Connack     Type = 2
	Publish     Type = 3
	Puback      Type = 4
	Pubrec      Type = 5
	Pubrel      Type = 6
	Pubcomp     Type = 7
	Subscribe   Type = 8
	Suback      Type = 9
	Unsubscribe Type = 10
	Unsuback    Type = 11
	Pingreq     Type = 12
	Pingresp    Type = 13
	Disconnect  Type = 14
	Auth        Type = 15
)

var names = [...]string{"RESERVED", "CONNECT", "CONNACK", "PUBLISH", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP",
	"SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PINGREQ", "PINGRESP", "DISCONNECT", "AUTH"}

func (t Type) String() string { return names[t&15] }

// maxSize limits what one packet may take in memory.
const maxSize = 16 << 20

// Filter is one topic filter of a SUBSCRIBE packet.
type Filter struct {
	Topic string
	QoS   byte
}

// Packet is a decoded control packet. Only the fields of its type are set.
type Packet struct {
	Type   Type
	ID     uint16
	Reason byte

	// PUBLISH
	Topic   string
	Payload []byte
	QoS     byte
	Dup     bool
	Retain  bool

	// CONNECT
	Version  byte
	ClientID string
	Clean    bool
	Expiry   uint32

	// SUBSCRIBE and UNSUBSCRIBE
	Filters []Filter
}

var errShort = errors.New("packet ends too early")

// Read reads one packet. version is 0 until CONNECT has been read.
func Read(r *bufio.Reader, version byte) (*Packet, error) {
	head, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	size, err := readVarint(r)
	if err != nil {
		return nil, err
	}
	if size > maxSize {
		return nil, fmt.Errorf("packet of %d bytes is too large", size)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	p := &Packet{Type: Type(head >> 4)}
	d := &decoder{buf: body}
	switch p.Type {
	case Connect:
		d.connect(p)
	case Publish:
		p.Dup, p.QoS, p.Retain = head&8 != 0, head>>1&3, head&1 != 0
		if p.QoS == 3 {
			return nil, errors.New("PUBLISH with QoS 3")
		}
		p.Topic = d.text()
		if p.QoS > 0 {
			p.ID = d.u16()
		}
		if version == 5 {
			d.properties(nil)
		}
		p.Payload = d.buf
	case Connack:
		p.Clean = d.u8()&1 == 0 // session present is the opposite of a clean start
		p.Reason = d.u8()
	case Puback, Pubrec, Pubrel, Pubcomp:
		p.ID = d.u16()
		if version == 5 && len(d.buf) > 0 {
			p.Reason = d.u8()
		}
	case Subscribe, Unsubscribe:
		p.ID = d.u16()
		if version == 5 {
			d.properties(nil)
		}
		for d.err == nil && len(d.buf) > 0 {
			f := Filter{Topic: d.text()}
			if p.Type == Subscribe {
				f.QoS = d.u8() & 3
			}
			p.Filters = append(p.Filters, f)
		}
	case Suback, Unsuback:
		p.ID = d.u16()
	case Pingreq, Pingresp, Auth:
	case Disconnect:
		if version == 5 && len(d.buf) > 0 {
			p.Reason = d.u8()
		}
	default:
		return nil, errors.New("unknown packet type 0")
	}
	if d.err != nil {
		return nil, fmt.Errorf("%s: %w", p.Type, d.err)
	}
	return p, nil
}

// Append encodes p and adds it to buf.
func Append(buf []byte, p *Packet, version byte) []byte {
	head := byte(p.Type) << 4
	var b []byte
	switch p.Type {
	case Connect:
		b = appendText(b, "MQTT")
		flags := byte(0)
		if p.Clean {
			flags = 2
		}
		b = append(b, version, flags, 0, 60)
		if version == 5 {
			if p.Expiry > 0 {
				b = append(b, 5, 0x11)
				b = binary.BigEndian.AppendUint32(b, p.Expiry)
			} else {
				b = append(b, 0)
			}
		}
		b = appendText(b, p.ClientID)
	case Connack:
		present := byte(1)
		if p.Clean {
			present = 0
		}
		b = append(b, present, p.Reason)
		if version == 5 {
			b = append(b, 0)
		}
	case Publish:
		head |= p.QoS << 1
		if p.Dup {
			head |= 8
		}
		if p.Retain {
			head |= 1
		}
		b = appendText(b, p.Topic)
		if p.QoS > 0 {
			b = binary.BigEndian.AppendUint16(b, p.ID)
		}
		if version == 5 {
			b = append(b, 0)
		}
		b = append(b, p.Payload...)
	case Puback, Pubrec, Pubrel, Pubcomp:
		if p.Type == Pubrel {
			head |= 2
		}
		b = binary.BigEndian.AppendUint16(b, p.ID)
		if version == 5 && p.Reason != 0 {
			b = append(b, p.Reason)
		}
	case Subscribe, Unsubscribe:
		head |= 2
		b = binary.BigEndian.AppendUint16(b, p.ID)
		if version == 5 {
			b = append(b, 0)
		}
		for _, f := range p.Filters {
			b = appendText(b, f.Topic)
			if p.Type == Subscribe {
				b = append(b, f.QoS)
			}
		}
	case Suback, Unsuback:
		b = binary.BigEndian.AppendUint16(b, p.ID)
		if version == 5 {
			b = append(b, 0)
		}
		if p.Type == Suback || version == 5 {
			for _, f := range p.Filters {
				b = append(b, f.QoS)
			}
		}
	}
	buf = append(buf, head)
	buf = binary.AppendUvarint(buf, uint64(len(b))) // MQTT lengths use the same encoding
	return append(buf, b...)
}

func appendText(b []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint16(b, uint16(len(s))), s...)
}

func readVarint(r io.ByteReader) (int, error) {
	value := 0
	for shift := 0; shift < 28; shift += 7 {
		b, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		value |= int(b&127) << shift
		if b < 128 {
			return value, nil
		}
	}
	return 0, errors.New("packet length is not valid")
}

// decoder takes values from the front of buf and remembers the first error.
type decoder struct {
	buf []byte
	err error
}

func (d *decoder) take(n int) []byte {
	if d.err != nil || n > len(d.buf) {
		if d.err == nil {
			d.err = errShort
		}
		return make([]byte, min(n, 4))
	}
	part := d.buf[:n]
	d.buf = d.buf[n:]
	return part
}

func (d *decoder) u8() byte     { return d.take(1)[0] }
func (d *decoder) u16() uint16  { return binary.BigEndian.Uint16(d.take(2)) }
func (d *decoder) u32() uint32  { return binary.BigEndian.Uint32(d.take(4)) }
func (d *decoder) text() string { return string(d.take(int(d.u16()))) }

func (d *decoder) varint() int {
	value := 0
	for shift := 0; shift < 28; shift += 7 {
		b := d.u8()
		value |= int(b&127) << shift
		if b < 128 {
			return value
		}
	}
	d.err = errors.New("length is not valid")
	return 0
}

func (d *decoder) connect(p *Packet) {
	name := d.text()
	p.Version = d.u8()
	flags := d.u8()
	d.u16() // keep alive
	if d.err != nil {
		return
	}
	if name != "MQTT" || (p.Version != 4 && p.Version != 5) {
		d.err = fmt.Errorf("protocol %q version %d is not supported, only MQTT 3.1.1 and 5.0", name, p.Version)
		return
	}
	p.Clean = flags&2 != 0
	if p.Version == 5 {
		d.properties(p)
	}
	p.ClientID = d.text()
	// The will, user name and password that may follow do not matter for the test.
	d.buf = nil
}

// properties skips the MQTT 5 properties. From CONNECT it keeps the session expiry.
func (d *decoder) properties(p *Packet) {
	props := decoder{buf: d.take(d.varint()), err: d.err}
	if p == nil {
		d.err = props.err
		return
	}
	for props.err == nil && len(props.buf) > 0 {
		switch id := props.u8(); id {
		case 0x11:
			p.Expiry = props.u32()
		case 0x21, 0x22:
			props.u16()
		case 0x27:
			props.u32()
		case 0x17, 0x19:
			props.u8()
		case 0x26:
			props.text()
			props.text()
		case 0x15, 0x16:
			props.text()
		default:
			props.err = fmt.Errorf("unknown property %#x", id)
		}
	}
	d.err = props.err
}
