package mqtt

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
)

// Message is an inbound PUBLISH. For QoS 1 the receiver must call Ack once the
// message is safely handled; until then the broker will redeliver it after a reconnect.
type Message struct {
	Topic    string
	Payload  []byte
	QoS      byte
	Dup      bool
	PacketID uint16
	c        *Client
}

// Ack sends PUBACK for a QoS 1 message. It is a no-op for QoS 0.
func (m *Message) Ack() error {
	if m.QoS == 0 {
		return nil
	}
	return m.c.write(&Packet{Type: PUBACK, PacketID: m.PacketID})
}

// Options configure a connection.
type Options struct {
	Addr         string
	ClientID     string
	CleanSession bool
	KeepAlive    time.Duration // 0 = 30 s
	MaxInflight  int           // outbound QoS 1 messages awaiting PUBACK; 0 = 64
	OnMessage    func(*Message)
	DialTimeout  time.Duration
}

var ErrClosed = errors.New("mqtt: connection closed")

// Client is one MQTT connection. It does not reconnect by itself: when Done() fires,
// create a new Client (the session survives on the broker if CleanSession is false).
type Client struct {
	opts Options
	conn net.Conn

	wmu sync.Mutex
	bw  *bufio.Writer

	mu      sync.Mutex
	nextID  uint16
	pending map[uint16]chan error
	slots   chan struct{}

	done    chan struct{}
	errOnce sync.Once
	err     error

	SessionPresent bool
}

// Connect dials the broker and completes the CONNECT/CONNACK handshake.
func Connect(opts Options) (*Client, error) {
	if opts.KeepAlive == 0 {
		opts.KeepAlive = 30 * time.Second
	}
	if opts.MaxInflight == 0 {
		opts.MaxInflight = 64
	}
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("tcp", opts.Addr, opts.DialTimeout)
	if err != nil {
		return nil, err
	}
	c := &Client{
		opts:    opts,
		conn:    conn,
		bw:      bufio.NewWriterSize(conn, 32<<10),
		pending: make(map[uint16]chan error),
		slots:   make(chan struct{}, opts.MaxInflight),
		done:    make(chan struct{}),
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	connect := &Packet{Type: CONNECT, ClientID: opts.ClientID, CleanSession: opts.CleanSession,
		KeepAlive: uint16(opts.KeepAlive / time.Second)}
	_ = conn.SetDeadline(time.Now().Add(opts.DialTimeout))
	if err := c.write(connect); err != nil {
		conn.Close()
		return nil, err
	}
	ack, err := ReadPacket(br)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if ack.Type != CONNACK || ack.ReturnCode != 0 {
		conn.Close()
		return nil, fmt.Errorf("mqtt: connect refused (type %d, code %d)", ack.Type, ack.ReturnCode)
	}
	_ = conn.SetDeadline(time.Time{})
	c.SessionPresent = ack.SessionPresent
	go c.readLoop(br)
	go c.pingLoop()
	return c, nil
}

// Done is closed when the connection ends.
func (c *Client) Done() <-chan struct{} { return c.done }

// Err returns why the connection ended.
func (c *Client) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

func (c *Client) fail(err error) {
	c.errOnce.Do(func() {
		c.err = err
		c.conn.Close()
		close(c.done)
		c.mu.Lock()
		for id, ch := range c.pending {
			ch <- ErrClosed
			delete(c.pending, id)
		}
		c.mu.Unlock()
	})
}

// Close sends DISCONNECT and closes the connection.
func (c *Client) Close() {
	_ = c.write(&Packet{Type: DISCONNECT})
	c.fail(ErrClosed)
}

func (c *Client) write(p *Packet) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	select {
	case <-c.done:
		return ErrClosed
	default:
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.bw.Write(p.Encode()); err != nil {
		go c.fail(err)
		return err
	}
	if err := c.bw.Flush(); err != nil {
		go c.fail(err)
		return err
	}
	return nil
}

func (c *Client) allocID(ch chan error) uint16 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		c.nextID++
		if c.nextID == 0 {
			c.nextID = 1
		}
		if _, used := c.pending[c.nextID]; !used {
			c.pending[c.nextID] = ch
			return c.nextID
		}
	}
}

// PublishAsync sends a PUBLISH. For QoS 1 it blocks while MaxInflight messages are
// unacknowledged, and the returned channel receives nil on PUBACK or an error if the
// connection drops first. For QoS 0 the channel is already resolved.
func (c *Client) PublishAsync(topic string, payload []byte, qos byte, dup bool) <-chan error {
	res := make(chan error, 1)
	p := &Packet{Type: PUBLISH, Topic: topic, Payload: payload, QoS: qos, Dup: dup}
	if qos == 0 {
		res <- c.write(p)
		return res
	}
	select {
	case c.slots <- struct{}{}:
	case <-c.done:
		res <- ErrClosed
		return res
	}
	inner := make(chan error, 1)
	p.PacketID = c.allocID(inner)
	go func() {
		err := <-inner
		<-c.slots
		res <- err
	}()
	if err := c.write(p); err != nil {
		c.mu.Lock()
		if ch, ok := c.pending[p.PacketID]; ok {
			delete(c.pending, p.PacketID)
			ch <- err
		}
		c.mu.Unlock()
	}
	return res
}

// Publish sends and, for QoS 1, waits for the PUBACK.
func (c *Client) Publish(topic string, payload []byte, qos byte) error {
	return <-c.PublishAsync(topic, payload, qos, false)
}

// Subscribe subscribes to filters at the given QoS and waits for SUBACK.
func (c *Client) Subscribe(qos byte, filters ...string) error {
	ch := make(chan error, 1)
	id := c.allocID(ch)
	qs := make([]byte, len(filters))
	for i := range qs {
		qs[i] = qos
	}
	if err := c.write(&Packet{Type: SUBSCRIBE, PacketID: id, Filters: filters, QoSs: qs}); err != nil {
		return err
	}
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		return errors.New("mqtt: subscribe timed out")
	}
}

func (c *Client) resolve(id uint16, err error) {
	c.mu.Lock()
	ch, ok := c.pending[id]
	delete(c.pending, id)
	c.mu.Unlock()
	if ok {
		ch <- err
	}
}

func (c *Client) readLoop(br *bufio.Reader) {
	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(c.opts.KeepAlive * 2))
		p, err := ReadPacket(br)
		if err != nil {
			c.fail(err)
			return
		}
		switch p.Type {
		case PUBLISH:
			if c.opts.OnMessage != nil {
				c.opts.OnMessage(&Message{Topic: p.Topic, Payload: p.Payload, QoS: p.QoS, Dup: p.Dup, PacketID: p.PacketID, c: c})
			} else if p.QoS == 1 {
				_ = c.write(&Packet{Type: PUBACK, PacketID: p.PacketID})
			}
		case PUBACK:
			c.resolve(p.PacketID, nil)
		case SUBACK:
			var err error
			for _, q := range p.QoSs {
				if q == 0x80 {
					err = errors.New("mqtt: subscription refused")
				}
			}
			c.resolve(p.PacketID, err)
		case UNSUBACK:
			c.resolve(p.PacketID, nil)
		case PINGRESP:
		}
	}
}

func (c *Client) pingLoop() {
	t := time.NewTicker(c.opts.KeepAlive / 2)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-t.C:
			if err := c.write(&Packet{Type: PINGREQ}); err != nil {
				return
			}
		}
	}
}
