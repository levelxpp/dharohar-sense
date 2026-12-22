package mqtt

import (
	"bufio"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// BrokerConfig tunes the broker.
type BrokerConfig struct {
	// MaxQueued caps messages held for one session (queued + in flight). When a
	// subscriber's queue is full, publishers to it are blocked (their PUBACK is
	// delayed), so backpressure reaches the devices instead of messages being dropped.
	MaxQueued int
	// MaxInflight caps unacknowledged QoS 1 messages sent to one subscriber.
	MaxInflight int
}

// Broker is a small MQTT 3.1.1 broker.
type Broker struct {
	cfg      BrokerConfig
	mu       sync.Mutex
	sessions map[string]*session

	MsgsIn, MsgsOut, Connects atomic.Int64
}

type queued struct {
	topic   string
	payload []byte
	qos     byte
	dup     bool
}

type session struct {
	id      string
	clean   bool
	filters map[string]byte

	mu       sync.Mutex
	cond     *sync.Cond
	queue    []queued
	inflight map[uint16]queued
	order    []uint16 // inflight packet ids, oldest first
	nextID   uint16
	conn     *bconn
}

type bconn struct {
	nc  net.Conn
	wmu sync.Mutex
	bw  *bufio.Writer
	s   *session
	gen chan struct{} // closed when this connection ends
}

// NewBroker returns a broker.
func NewBroker(cfg BrokerConfig) *Broker {
	if cfg.MaxQueued == 0 {
		cfg.MaxQueued = 200000
	}
	if cfg.MaxInflight == 0 {
		cfg.MaxInflight = 1000
	}
	return &Broker{cfg: cfg, sessions: make(map[string]*session)}
}

// Serve accepts connections until the listener is closed.
func (b *Broker) Serve(ln net.Listener) error {
	for {
		nc, err := ln.Accept()
		if err != nil {
			return err
		}
		go b.handle(nc)
	}
}

// QueueDepth returns the total number of messages held for all sessions.
func (b *Broker) QueueDepth() int {
	b.mu.Lock()
	ss := make([]*session, 0, len(b.sessions))
	for _, s := range b.sessions {
		ss = append(ss, s)
	}
	b.mu.Unlock()
	n := 0
	for _, s := range ss {
		s.mu.Lock()
		n += len(s.queue) + len(s.inflight)
		s.mu.Unlock()
	}
	return n
}

// Sessions returns the number of sessions (connected or persistent).
func (b *Broker) Sessions() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.sessions)
}

func (b *Broker) handle(nc net.Conn) {
	defer nc.Close()
	br := bufio.NewReaderSize(nc, 16<<10)
	_ = nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	p, err := ReadPacket(br)
	if err != nil || p.Type != CONNECT {
		return
	}
	keep := time.Duration(p.KeepAlive) * time.Second
	if keep == 0 {
		keep = 5 * time.Minute
	}
	if p.ClientID == "" {
		p.ClientID = nc.RemoteAddr().String()
		p.CleanSession = true
	}
	b.Connects.Add(1)

	c := &bconn{nc: nc, bw: bufio.NewWriterSize(nc, 32<<10), gen: make(chan struct{})}
	s, present := b.attach(p.ClientID, p.CleanSession, c)
	c.s = s
	if err := c.write(&Packet{Type: CONNACK, SessionPresent: present}); err != nil {
		b.detach(s, c)
		return
	}
	go b.sendLoop(s, c)
	defer b.detach(s, c)

	for {
		_ = nc.SetReadDeadline(time.Now().Add(keep * 3 / 2))
		p, err := ReadPacket(br)
		if err != nil {
			return
		}
		switch p.Type {
		case PUBLISH:
			b.MsgsIn.Add(1)
			b.route(queued{topic: p.Topic, payload: p.Payload, qos: p.QoS})
			if p.QoS == 1 {
				if c.write(&Packet{Type: PUBACK, PacketID: p.PacketID}) != nil {
					return
				}
			}
		case PUBACK:
			s.mu.Lock()
			if _, ok := s.inflight[p.PacketID]; ok {
				delete(s.inflight, p.PacketID)
				for i, id := range s.order {
					if id == p.PacketID {
						s.order = append(s.order[:i], s.order[i+1:]...)
						break
					}
				}
			}
			s.cond.Broadcast()
			s.mu.Unlock()
		case SUBSCRIBE:
			granted := make([]byte, len(p.Filters))
			b.mu.Lock()
			for i, f := range p.Filters {
				q := p.QoSs[i]
				if q > 1 {
					q = 1
				}
				s.filters[f] = q
				granted[i] = q
			}
			b.mu.Unlock()
			if c.write(&Packet{Type: SUBACK, PacketID: p.PacketID, QoSs: granted}) != nil {
				return
			}
		case UNSUBSCRIBE:
			b.mu.Lock()
			for _, f := range p.Filters {
				delete(s.filters, f)
			}
			b.mu.Unlock()
			if c.write(&Packet{Type: UNSUBACK, PacketID: p.PacketID}) != nil {
				return
			}
		case PINGREQ:
			if c.write(&Packet{Type: PINGRESP}) != nil {
				return
			}
		case DISCONNECT:
			return
		}
	}
}

func (b *Broker) attach(id string, clean bool, c *bconn) (*session, bool) {
	b.mu.Lock()
	s, ok := b.sessions[id]
	if ok && clean {
		// A clean session replaces the old one entirely.
		old := s
		delete(b.sessions, id)
		ok = false
		b.mu.Unlock()
		old.mu.Lock()
		if old.conn != nil {
			old.conn.nc.Close()
		}
		old.mu.Unlock()
		b.mu.Lock()
	}
	if !ok {
		s = &session{id: id, clean: clean, filters: make(map[string]byte), inflight: make(map[uint16]queued)}
		s.cond = sync.NewCond(&s.mu)
		b.sessions[id] = s
	}
	b.mu.Unlock()

	s.mu.Lock()
	if s.conn != nil { // take over from an older connection with the same id
		s.conn.nc.Close()
		for s.conn != nil {
			s.cond.Wait()
		}
	}
	s.conn = c
	s.clean = clean
	s.cond.Broadcast()
	s.mu.Unlock()
	return s, ok
}

func (b *Broker) detach(s *session, c *bconn) {
	c.nc.Close()
	s.mu.Lock()
	if s.conn == c {
		s.conn = nil
		close(c.gen)
		// Unacknowledged messages go back to the front of the queue, marked DUP.
		if len(s.order) > 0 {
			back := make([]queued, 0, len(s.order)+len(s.queue))
			for _, id := range s.order {
				m := s.inflight[id]
				m.dup = true
				back = append(back, m)
			}
			s.queue = append(back, s.queue...)
			s.inflight = make(map[uint16]queued)
			s.order = nil
		}
	}
	clean := s.clean
	s.cond.Broadcast()
	s.mu.Unlock()
	if clean {
		b.mu.Lock()
		if cur, ok := b.sessions[s.id]; ok && cur == s {
			delete(b.sessions, s.id)
		}
		b.mu.Unlock()
		s.mu.Lock()
		s.queue = nil
		s.cond.Broadcast()
		s.mu.Unlock()
	}
}

// route delivers a message to every matching session, blocking while a QoS 1
// subscriber's queue is full.
func (b *Broker) route(m queued) {
	type target struct {
		s   *session
		qos byte
	}
	var targets []target
	b.mu.Lock()
	for _, s := range b.sessions {
		best := -1
		for f, q := range s.filters {
			if int(q) > best && Match(f, m.topic) {
				best = int(q)
			}
		}
		if best >= 0 {
			targets = append(targets, target{s, byte(best)})
		}
	}
	b.mu.Unlock()
	for _, t := range targets {
		q := m.qos
		if t.qos < q {
			q = t.qos
		}
		s := t.s
		s.mu.Lock()
		if q == 0 && s.conn == nil {
			s.mu.Unlock()
			continue // QoS 0 is never stored for offline clients
		}
		for len(s.queue)+len(s.inflight) >= b.cfg.MaxQueued && !(s.clean && s.conn == nil) {
			s.cond.Wait()
		}
		if s.clean && s.conn == nil {
			s.mu.Unlock()
			continue
		}
		s.queue = append(s.queue, queued{topic: m.topic, payload: m.payload, qos: q})
		s.cond.Broadcast()
		s.mu.Unlock()
	}
}

func (b *Broker) sendLoop(s *session, c *bconn) {
	for {
		s.mu.Lock()
		for s.conn == c && (len(s.queue) == 0 || len(s.inflight) >= b.cfg.MaxInflight) {
			s.cond.Wait()
		}
		if s.conn != c {
			s.mu.Unlock()
			return
		}
		// Take as many as the in-flight window allows, then write them without the lock.
		var out []*Packet
		for len(s.queue) > 0 && len(s.inflight) < b.cfg.MaxInflight && len(out) < 256 {
			m := s.queue[0]
			s.queue[0] = queued{}
			s.queue = s.queue[1:]
			p := &Packet{Type: PUBLISH, Topic: m.topic, Payload: m.payload, QoS: m.qos, Dup: m.dup}
			if m.qos == 1 {
				for {
					s.nextID++
					if s.nextID == 0 {
						s.nextID = 1
					}
					if _, used := s.inflight[s.nextID]; !used {
						break
					}
				}
				p.PacketID = s.nextID
				s.inflight[p.PacketID] = m
				s.order = append(s.order, p.PacketID)
			}
			out = append(out, p)
		}
		if len(s.queue) == 0 {
			s.queue = nil // let the backing array go
		}
		s.cond.Broadcast() // queue space freed for blocked publishers
		s.mu.Unlock()
		if err := c.writeMany(out); err != nil {
			c.nc.Close()
			return
		}
		b.MsgsOut.Add(int64(len(out)))
	}
}

func (c *bconn) write(p *Packet) error { return c.writeMany([]*Packet{p}) }

func (c *bconn) writeMany(ps []*Packet) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(30 * time.Second))
	for _, p := range ps {
		if _, err := c.bw.Write(p.Encode()); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

// Logf is used for broker diagnostics.
var Logf = log.Printf
