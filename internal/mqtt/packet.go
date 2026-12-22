// Package mqtt is a small MQTT 3.1.1 implementation: a client and a broker that
// support QoS 0 and 1, persistent sessions, retained-less publish/subscribe and the
// '+' / '#' wildcards. It is what the project needs and no more (no QoS 2, no will
// messages, no retained messages, no auth). Packets follow the OASIS MQTT 3.1.1 spec,
// so the client also works against Mosquitto and the broker against any 3.1.1 device.
package mqtt

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Packet types.
const (
	CONNECT     = 1
	CONNACK     = 2
	PUBLISH     = 3
	PUBACK      = 4
	SUBSCRIBE   = 8
	SUBACK      = 9
	UNSUBSCRIBE = 10
	UNSUBACK    = 11
	PINGREQ     = 12
	PINGRESP    = 13
	DISCONNECT  = 14
)

// MaxPacket caps the remaining length we accept (a reading is a few hundred bytes).
const MaxPacket = 1 << 20

var ErrMalformed = errors.New("mqtt: malformed packet")

// Packet is a decoded control packet. Only the fields used by its type are set.
type Packet struct {
	Type  byte
	Flags byte

	// CONNECT
	ClientID     string
	CleanSession bool
	KeepAlive    uint16
	Username     string
	Password     string

	// CONNACK
	SessionPresent bool
	ReturnCode     byte

	// PUBLISH
	Topic   string
	Payload []byte
	QoS     byte
	Dup     bool
	Retain  bool

	// PUBLISH(qos>0), PUBACK, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK
	PacketID uint16

	// SUBSCRIBE / UNSUBSCRIBE
	Filters []string
	QoSs    []byte // SUBSCRIBE requested qos, SUBACK granted codes
}

// ReadPacket reads one packet.
func ReadPacket(r *bufio.Reader) (*Packet, error) {
	b0, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	n, err := readVarint(r)
	if err != nil {
		return nil, err
	}
	if n > MaxPacket {
		return nil, fmt.Errorf("mqtt: packet too large (%d bytes)", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	p := &Packet{Type: b0 >> 4, Flags: b0 & 0x0f}
	d := dec{b: body}
	switch p.Type {
	case CONNECT:
		proto := d.str()
		level := d.byte()
		flags := d.byte()
		p.KeepAlive = d.u16()
		p.ClientID = d.str()
		if flags&0x04 != 0 { // will flag: read and ignore will topic + message
			d.str()
			d.str()
		}
		if flags&0x80 != 0 {
			p.Username = d.str()
		}
		if flags&0x40 != 0 {
			p.Password = d.str()
		}
		p.CleanSession = flags&0x02 != 0
		if proto != "MQTT" && proto != "MQIsdp" {
			return nil, fmt.Errorf("mqtt: unknown protocol %q", proto)
		}
		_ = level
	case CONNACK:
		p.SessionPresent = d.byte()&1 == 1
		p.ReturnCode = d.byte()
	case PUBLISH:
		p.QoS = (p.Flags >> 1) & 3
		p.Dup = p.Flags&8 != 0
		p.Retain = p.Flags&1 != 0
		p.Topic = d.str()
		if p.QoS > 0 {
			p.PacketID = d.u16()
		}
		p.Payload = d.rest()
	case PUBACK, UNSUBACK:
		p.PacketID = d.u16()
	case SUBSCRIBE:
		p.PacketID = d.u16()
		for d.left() > 0 && d.err == nil {
			p.Filters = append(p.Filters, d.str())
			p.QoSs = append(p.QoSs, d.byte())
		}
	case SUBACK:
		p.PacketID = d.u16()
		p.QoSs = d.rest()
	case UNSUBSCRIBE:
		p.PacketID = d.u16()
		for d.left() > 0 && d.err == nil {
			p.Filters = append(p.Filters, d.str())
		}
	case PINGREQ, PINGRESP, DISCONNECT:
	default:
		return nil, fmt.Errorf("mqtt: unsupported packet type %d", p.Type)
	}
	if d.err != nil {
		return nil, ErrMalformed
	}
	return p, nil
}

// Encode serialises the packet.
func (p *Packet) Encode() []byte {
	var e enc
	flags := byte(0)
	switch p.Type {
	case CONNECT:
		e.str("MQTT")
		e.byte(4)
		f := byte(0)
		if p.CleanSession {
			f |= 0x02
		}
		if p.Username != "" {
			f |= 0x80
		}
		if p.Password != "" {
			f |= 0x40
		}
		e.byte(f)
		e.u16(p.KeepAlive)
		e.str(p.ClientID)
		if p.Username != "" {
			e.str(p.Username)
		}
		if p.Password != "" {
			e.str(p.Password)
		}
	case CONNACK:
		if p.SessionPresent {
			e.byte(1)
		} else {
			e.byte(0)
		}
		e.byte(p.ReturnCode)
	case PUBLISH:
		flags = p.QoS << 1
		if p.Dup {
			flags |= 8
		}
		if p.Retain {
			flags |= 1
		}
		e.str(p.Topic)
		if p.QoS > 0 {
			e.u16(p.PacketID)
		}
		e.b = append(e.b, p.Payload...)
	case PUBACK, UNSUBACK:
		e.u16(p.PacketID)
	case SUBSCRIBE:
		flags = 2
		e.u16(p.PacketID)
		for i, f := range p.Filters {
			e.str(f)
			e.byte(p.QoSs[i])
		}
	case SUBACK:
		e.u16(p.PacketID)
		e.b = append(e.b, p.QoSs...)
	case UNSUBSCRIBE:
		flags = 2
		e.u16(p.PacketID)
		for _, f := range p.Filters {
			e.str(f)
		}
	}
	out := make([]byte, 0, len(e.b)+5)
	out = append(out, p.Type<<4|flags)
	out = appendVarint(out, len(e.b))
	return append(out, e.b...)
}

func readVarint(r *bufio.Reader) (int, error) {
	v, mul := 0, 1
	for i := 0; i < 4; i++ {
		b, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		v += int(b&127) * mul
		if b&128 == 0 {
			return v, nil
		}
		mul *= 128
	}
	return 0, ErrMalformed
}

func appendVarint(b []byte, n int) []byte {
	for {
		d := byte(n % 128)
		n /= 128
		if n > 0 {
			d |= 128
		}
		b = append(b, d)
		if n == 0 {
			return b
		}
	}
}

type dec struct {
	b   []byte
	err error
}

func (d *dec) left() int { return len(d.b) }
func (d *dec) take(n int) []byte {
	if d.err != nil || len(d.b) < n {
		d.err = ErrMalformed
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}
func (d *dec) byte() byte {
	p := d.take(1)
	if p == nil {
		return 0
	}
	return p[0]
}
func (d *dec) u16() uint16 {
	p := d.take(2)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint16(p)
}
func (d *dec) str() string { return string(d.take(int(d.u16()))) }
func (d *dec) rest() []byte {
	out := make([]byte, len(d.b))
	copy(out, d.b)
	d.b = nil
	return out
}

type enc struct{ b []byte }

func (e *enc) byte(v byte)  { e.b = append(e.b, v) }
func (e *enc) u16(v uint16) { e.b = binary.BigEndian.AppendUint16(e.b, v) }
func (e *enc) str(s string) {
	e.u16(uint16(len(s)))
	e.b = append(e.b, s...)
}

// Match reports whether topic matches a subscription filter with '+' and '#'.
func Match(filter, topic string) bool {
	fi, ti := 0, 0
	for {
		fEnd := indexOrEnd(filter, fi)
		tEnd := indexOrEnd(topic, ti)
		fl := filter[fi:fEnd]
		if fl == "#" {
			return true
		}
		if ti > len(topic) {
			return false
		}
		tl := topic[ti:tEnd]
		if fl != "+" && fl != tl {
			return false
		}
		lastF, lastT := fEnd == len(filter), tEnd == len(topic)
		if lastF && lastT {
			return true
		}
		if lastT {
			// "a/b" matches "a/b/#"
			return !lastF && filter[fEnd+1:] == "#"
		}
		if lastF {
			return false
		}
		fi, ti = fEnd+1, tEnd+1
	}
}

func indexOrEnd(s string, from int) int {
	for i := from; i < len(s); i++ {
		if s[i] == '/' {
			return i
		}
	}
	return len(s)
}
