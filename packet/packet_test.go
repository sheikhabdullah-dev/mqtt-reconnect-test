package packet

import (
	"bufio"
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func read(data []byte, version byte) (*Packet, error) {
	return Read(bufio.NewReader(bytes.NewReader(data)), version)
}

func TestRoundTrip(t *testing.T) {
	long := []byte(strings.Repeat("x", 20000))
	for _, version := range []byte{4, 5} {
		for _, p := range []*Packet{
			{Type: Connect, Version: version, ClientID: "a", Clean: true},
			{Type: Connect, Version: version, ClientID: "ü"},
			{Type: Connack, Clean: true},
			{Type: Connack},
			{Type: Publish, Topic: "a/b", Payload: []byte("hi"), QoS: 2, ID: 7, Dup: true, Retain: true},
			{Type: Publish, Topic: "a", Payload: long},
			{Type: Puback, ID: 65535},
			{Type: Pubrec, ID: 1},
			{Type: Pubrel, ID: 2},
			{Type: Pubcomp, ID: 3},
			{Type: Subscribe, ID: 4, Filters: []Filter{{"a/#", 1}, {"+/b", 2}}},
			{Type: Suback, ID: 4},
			{Type: Unsubscribe, ID: 5, Filters: []Filter{{"a/#", 0}}},
			{Type: Unsuback, ID: 5},
			{Type: Pingreq},
			{Type: Pingresp},
			{Type: Disconnect},
		} {
			got, err := read(Append(nil, p, version), version)
			if err != nil {
				t.Errorf("version %d %s: %v", version, p.Type, err)
			} else if !reflect.DeepEqual(got, p) {
				t.Errorf("version %d %s:\n got %+v\nwant %+v", version, p.Type, got, p)
			}
		}
	}
}

// The bytes below are written out by hand from the MQTT standard.
func TestKnownBytes(t *testing.T) {
	connect := "\x10\x19\x00\x04MQTT\x05\xc2\x00\x3c\x05\x11\x00\x00\x00\x0a\x00\x01c\x00\x01u\x00\x01p"
	p, err := read([]byte(connect), 0)
	if err != nil {
		t.Fatal(err)
	}
	if p.Version != 5 || !p.Clean || p.Expiry != 10 || p.ClientID != "c" {
		t.Errorf("CONNECT: %+v", p)
	}
	// Topic "a/b", ID 10, one user property, payload "x"
	publish := "\x3d\x10\x00\x03a/b\x00\x0a\x07\x26\x00\x01k\x00\x01vx"
	if p, err = read([]byte(publish), 5); err != nil {
		t.Fatal(err)
	}
	if p.Topic != "a/b" || p.ID != 10 || p.QoS != 2 || !p.Dup || !p.Retain || string(p.Payload) != "x" {
		t.Errorf("PUBLISH: %+v", p)
	}
	if got := Append(nil, &Packet{Type: Pubrel, ID: 258}, 4); string(got) != "\x62\x02\x01\x02" {
		t.Errorf("PUBREL: %x", got)
	}
	if got := Append(nil, &Packet{Type: Suback, ID: 1, Filters: []Filter{{"a", 2}}}, 5); string(got) != "\x90\x04\x00\x01\x00\x02" {
		t.Errorf("SUBACK: %x", got)
	}
}

func TestBadPackets(t *testing.T) {
	for name, data := range map[string]string{
		"old protocol":   "\x10\x0f\x00\x06MQIsdp\x03\x02\x00\x3c\x00\x01a",
		"qos 3":          "\x36\x05\x00\x01a\x00\x01",
		"type 0":         "\x00\x00",
		"length too big": "\x30\xff\xff\xff\xff\x01",
		"topic too long": "\x30\x03\x00\x09a",
		"no id":          "\x40\x01\x00",
		"cut off":        "\x30\x09\x00",
	} {
		if p, err := read([]byte(data), 4); err == nil {
			t.Errorf("%s: read as %+v", name, p)
		}
	}
}

func FuzzRead(f *testing.F) {
	f.Add([]byte("\x10\x19\x00\x04MQTT\x05\xc2\x00\x3c\x05\x11\x00\x00\x00\x0a\x00\x01c\x00\x01u\x00\x01p"), byte(5))
	f.Add([]byte("\x82\x06\x00\x01\x00\x01a\x02"), byte(4))
	f.Fuzz(func(t *testing.T, data []byte, version byte) {
		p, err := read(data, version)
		if err != nil || p.Type == Connect || p.Type == Suback || p.Type == Unsuback {
			return
		}
		again, err := read(Append(nil, p, version), version)
		if err != nil {
			t.Fatalf("%+v cannot be read again: %v", p, err)
		}
		if again.Type != p.Type || again.ID != p.ID || again.Topic != p.Topic {
			t.Fatalf("%+v became %+v", p, again)
		}
	})
}
