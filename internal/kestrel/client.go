// Package kestrel is a Go client for the Kestrel broker (github.com/levelxpp/Kestrel).
//
// Wire format (see Kestrel's include/kestrel/protocol.h):
//
//	frame    = [u32 length][payload]
//	request  = [u16 apiKey][u32 correlationId][body]
//	response = [u32 correlationId][u16 errorCode][body]   (error body = [str message])
//
// Strings are u16-length-prefixed, blobs u32-length-prefixed, integers big-endian.
// One Client owns one TCP connection and sends one request at a time; it is safe for
// concurrent use (requests are serialised by a mutex). It reconnects on the next call
// after any I/O error.
package kestrel

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"sync"
	"time"
)

const (
	apiCreateTopic  = 1
	apiProduce      = 2
	apiFetch        = 3
	apiCommitOffset = 4
	apiFetchOffset  = 5
	apiMetadata     = 6
	apiListOffsets  = 7
)

// Produce acknowledgement levels.
const (
	AcksLeader int16 = 1
	AcksAll    int16 = -1
)

// Error codes returned by the broker.
const (
	ErrNone              = 0
	ErrUnknownTopic      = 1
	ErrUnknownPartition  = 2
	ErrTopicExists       = 3
	ErrInvalidRequest    = 4
	ErrOffsetOutOfRange  = 5
	ErrOffsetNotFound    = 6
	ErrInvalidName       = 7
	ErrRecordTooLarge    = 8
	ErrNotLeader         = 9
	ErrNotEnoughReplicas = 10
	ErrRequestTimedOut   = 11
	ErrInternal          = 99
)

// BrokerError is an error reported by the broker (as opposed to a network error).
type BrokerError struct {
	Code    uint16
	Message string
}

func (e *BrokerError) Error() string { return fmt.Sprintf("kestrel error %d: %s", e.Code, e.Message) }

// IsCode reports whether err is a BrokerError with the given code.
func IsCode(err error, code uint16) bool {
	var be *BrokerError
	return errors.As(err, &be) && be.Code == code
}

// Retriable reports whether a failed request may succeed if sent again later.
// Network errors and replication-related broker errors are retriable.
func Retriable(err error) bool {
	var be *BrokerError
	if !errors.As(err, &be) {
		return true // network / I/O
	}
	switch be.Code {
	case ErrNotEnoughReplicas, ErrRequestTimedOut, ErrNotLeader, ErrInternal:
		return true
	}
	return false
}

// Record is a key/value pair to produce.
type Record struct {
	Key   []byte
	Value []byte
}

// StoredRecord is a record read back from a partition.
type StoredRecord struct {
	Offset    uint64
	Timestamp int64 // broker append time, ms since epoch
	Key       []byte
	Value     []byte
}

// FetchResult is the answer to a Fetch.
type FetchResult struct {
	HighWatermark  uint64
	LogStartOffset uint64
	Records        []StoredRecord
}

// Client talks to one broker.
type Client struct {
	addr    string
	timeout time.Duration

	mu   sync.Mutex
	conn net.Conn
	rd   *bufio.Reader
	corr uint32
	buf  []byte
}

// New returns a client for addr ("host:port"). It connects lazily.
func New(addr string) *Client {
	return &Client{addr: addr, timeout: 15 * time.Second}
}

// Addr returns the broker address.
func (c *Client) Addr() string { return c.addr }

// Close closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dropLocked()
}

func (c *Client) dropLocked() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn, c.rd = nil, nil
	return err
}

func (c *Client) connectLocked() error {
	if c.conn != nil {
		return nil
	}
	conn, err := net.DialTimeout("tcp", c.addr, 3*time.Second)
	if err != nil {
		return err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c.conn = conn
	c.rd = bufio.NewReaderSize(conn, 256<<10)
	return nil
}

// roundTrip sends one request body and returns the response body.
func (c *Client) roundTrip(api uint16, body []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.connectLocked(); err != nil {
		return nil, err
	}
	c.corr++
	corr := c.corr

	n := 2 + 4 + len(body)
	c.buf = c.buf[:0]
	c.buf = binary.BigEndian.AppendUint32(c.buf, uint32(n))
	c.buf = binary.BigEndian.AppendUint16(c.buf, api)
	c.buf = binary.BigEndian.AppendUint32(c.buf, corr)
	c.buf = append(c.buf, body...)

	_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	if _, err := c.conn.Write(c.buf); err != nil {
		c.dropLocked()
		return nil, err
	}
	var hdr [4]byte
	if _, err := io.ReadFull(c.rd, hdr[:]); err != nil {
		c.dropLocked()
		return nil, err
	}
	size := binary.BigEndian.Uint32(hdr[:])
	if size < 6 || size > 64<<20 {
		c.dropLocked()
		return nil, fmt.Errorf("kestrel: bad frame size %d", size)
	}
	resp := make([]byte, size)
	if _, err := io.ReadFull(c.rd, resp); err != nil {
		c.dropLocked()
		return nil, err
	}
	if got := binary.BigEndian.Uint32(resp[0:4]); got != corr {
		c.dropLocked()
		return nil, fmt.Errorf("kestrel: correlation id mismatch (sent %d, got %d)", corr, got)
	}
	code := binary.BigEndian.Uint16(resp[4:6])
	rest := resp[6:]
	if code != ErrNone {
		r := reader{b: rest}
		msg, _ := r.str()
		return nil, &BrokerError{Code: code, Message: msg}
	}
	return rest, nil
}

// CreateTopic creates a topic. An existing topic is not an error.
func (c *Client) CreateTopic(topic string, partitions uint32) error {
	var w writer
	w.str(topic)
	w.u32(partitions)
	_, err := c.roundTrip(apiCreateTopic, w.b)
	if IsCode(err, ErrTopicExists) {
		return nil
	}
	return err
}

// Metadata lists topics and their partition counts.
func (c *Client) Metadata() (map[string]uint32, error) {
	resp, err := c.roundTrip(apiMetadata, nil)
	if err != nil {
		return nil, err
	}
	r := reader{b: resp}
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint32, n)
	for i := uint32(0); i < n; i++ {
		name, err := r.str()
		if err != nil {
			return nil, err
		}
		p, err := r.u32()
		if err != nil {
			return nil, err
		}
		out[name] = p
	}
	return out, nil
}

// Produce appends records to one partition and returns the base offset.
// partition = -1 lets the broker pick from the first record's key.
func (c *Client) Produce(topic string, partition int32, acks int16, recs []Record) (uint32, uint64, error) {
	var w writer
	w.str(topic)
	w.u32(uint32(partition))
	w.u16(uint16(acks))
	w.u32(uint32(len(recs)))
	for _, r := range recs {
		w.bytes(r.Key)
		w.bytes(r.Value)
	}
	resp, err := c.roundTrip(apiProduce, w.b)
	if err != nil {
		return 0, 0, err
	}
	r := reader{b: resp}
	p, err := r.u32()
	if err != nil {
		return 0, 0, err
	}
	base, err := r.u64()
	return p, base, err
}

// Fetch reads records from offset, up to maxBytes.
func (c *Client) Fetch(topic string, partition uint32, offset uint64, maxBytes uint32) (*FetchResult, error) {
	var w writer
	w.str(topic)
	w.u32(partition)
	w.u64(offset)
	w.u32(maxBytes)
	resp, err := c.roundTrip(apiFetch, w.b)
	if err != nil {
		return nil, err
	}
	r := reader{b: resp}
	res := &FetchResult{}
	if res.HighWatermark, err = r.u64(); err != nil {
		return nil, err
	}
	if res.LogStartOffset, err = r.u64(); err != nil {
		return nil, err
	}
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	raw, err := r.take(int(n))
	if err != nil {
		return nil, err
	}
	res.Records, err = DecodeRecords(raw)
	return res, err
}

// CommitOffset stores the next offset to read for (group, topic, partition).
func (c *Client) CommitOffset(group, topic string, partition uint32, offset uint64) error {
	var w writer
	w.str(group)
	w.str(topic)
	w.u32(partition)
	w.u64(offset)
	_, err := c.roundTrip(apiCommitOffset, w.b)
	return err
}

// FetchOffset returns the committed offset, or found=false if the group has none.
func (c *Client) FetchOffset(group, topic string, partition uint32) (offset uint64, found bool, err error) {
	var w writer
	w.str(group)
	w.str(topic)
	w.u32(partition)
	resp, err := c.roundTrip(apiFetchOffset, w.b)
	if IsCode(err, ErrOffsetNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	r := reader{b: resp}
	off, err := r.u64()
	return off, err == nil, err
}

// Offsets is the answer to ListOffsets.
type Offsets struct {
	LogStart, HighWatermark, LogEnd uint64
}

// ListOffsets returns a partition's log start, high watermark and log end.
func (c *Client) ListOffsets(topic string, partition uint32) (Offsets, error) {
	var w writer
	w.str(topic)
	w.u32(partition)
	resp, err := c.roundTrip(apiListOffsets, w.b)
	if err != nil {
		return Offsets{}, err
	}
	r := reader{b: resp}
	var o Offsets
	if o.LogStart, err = r.u64(); err != nil {
		return o, err
	}
	if o.HighWatermark, err = r.u64(); err != nil {
		return o, err
	}
	o.LogEnd, err = r.u64()
	return o, err
}

// DecodeRecords parses Kestrel's on-disk / on-wire record format:
//
//	[u64 offset][u32 bodyLen][u32 crc32(body)]  body = [i64 ts][u32 keyLen][key][u32 valueLen][value]
//
// A truncated record at the end (possible when maxBytes cuts a record) is ignored.
func DecodeRecords(raw []byte) ([]StoredRecord, error) {
	var out []StoredRecord
	for len(raw) >= 16 {
		off := binary.BigEndian.Uint64(raw[0:8])
		bodyLen := binary.BigEndian.Uint32(raw[8:12])
		crc := binary.BigEndian.Uint32(raw[12:16])
		if bodyLen < 16 || uint64(len(raw)-16) < uint64(bodyLen) {
			break
		}
		body := raw[16 : 16+bodyLen]
		if crc32.ChecksumIEEE(body) != crc {
			return out, fmt.Errorf("kestrel: record %d failed CRC check", off)
		}
		r := reader{b: body}
		ts, _ := r.u64()
		key, err := r.blob()
		if err != nil {
			return out, err
		}
		val, err := r.blob()
		if err != nil {
			return out, err
		}
		out = append(out, StoredRecord{Offset: off, Timestamp: int64(ts), Key: key, Value: val})
		raw = raw[16+bodyLen:]
	}
	return out, nil
}

// PartitionFor maps a key to a partition the same way the broker does (FNV-1a 64 mod n).
func PartitionFor(key string, n uint32) uint32 {
	return uint32(FNV1a(key) % uint64(n))
}

// FNV1a is 64-bit FNV-1a, identical to Kestrel's fnv1a().
func FNV1a(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// ---- encoding helpers ----

type writer struct{ b []byte }

func (w *writer) u16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *writer) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *writer) u64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }
func (w *writer) str(s string) {
	w.u16(uint16(len(s)))
	w.b = append(w.b, s...)
}
func (w *writer) bytes(p []byte) {
	w.u32(uint32(len(p)))
	w.b = append(w.b, p...)
}

var errShort = errors.New("kestrel: short response")

type reader struct{ b []byte }

func (r *reader) take(n int) ([]byte, error) {
	if n < 0 || len(r.b) < n {
		return nil, errShort
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out, nil
}
func (r *reader) u16() (uint16, error) {
	p, err := r.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(p), nil
}
func (r *reader) u32() (uint32, error) {
	p, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(p), nil
}
func (r *reader) u64() (uint64, error) {
	p, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(p), nil
}
func (r *reader) str() (string, error) {
	n, err := r.u16()
	if err != nil {
		return "", err
	}
	p, err := r.take(int(n))
	return string(p), err
}
func (r *reader) blob() ([]byte, error) {
	n, err := r.u32()
	if err != nil {
		return nil, err
	}
	p, err := r.take(int(n))
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(p))
	copy(out, p)
	return out, nil
}
