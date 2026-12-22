package kestrel

import (
	"context"
	"log"
	"time"
)

// Batch is a run of records from one partition.
type Batch struct {
	Partition uint32
	Records   []StoredRecord
	// Next is the offset to commit once every record in the batch is processed.
	Next uint64
	// Lag is high watermark minus Next at fetch time.
	Lag uint64
}

// Consumer reads a fixed set of partitions of one topic on behalf of a group.
//
// Kestrel stores committed offsets per (group, topic, partition) but has no group
// membership protocol, so partitions are assigned statically: run one process per
// disjoint partition set (e.g. --partitions 0-5 and --partitions 6-11).
type Consumer struct {
	C          *Client
	Group      string
	Topic      string
	Partitions []uint32
	MaxBytes   uint32

	pos map[uint32]uint64
}

// Start loads committed offsets. Partitions without one start at the log start.
func (c *Consumer) Start(ctx context.Context) error {
	if c.MaxBytes == 0 {
		c.MaxBytes = 1 << 20
	}
	c.pos = make(map[uint32]uint64, len(c.Partitions))
	for _, p := range c.Partitions {
		for {
			off, found, err := c.C.FetchOffset(c.Group, c.Topic, p)
			if err == nil {
				if !found {
					o, err2 := c.C.ListOffsets(c.Topic, p)
					if err2 != nil {
						err = err2
					} else {
						off = o.LogStart
					}
				}
			}
			if err == nil {
				c.pos[p] = off
				break
			}
			log.Printf("consumer %s: loading offset for %s-%d: %v (retrying)", c.Group, c.Topic, p, err)
			if !sleepCtx(ctx, time.Second) {
				return ctx.Err()
			}
		}
	}
	return nil
}

// Seek overrides the position of a partition (used when state is restored from a snapshot).
func (c *Consumer) Seek(p uint32, off uint64) { c.pos[p] = off }

// Position returns the next offset to read for p.
func (c *Consumer) Position(p uint32) uint64 { return c.pos[p] }

// Poll fetches once from every partition and returns the non-empty batches.
// The consumer's in-memory position advances; committing is up to the caller.
// When nothing is available it sleeps briefly (Kestrel's consumer Fetch does not long-poll).
func (c *Consumer) Poll(ctx context.Context) ([]Batch, error) {
	idle := time.Duration(0)
	for {
		var out []Batch
		var firstErr error
		for _, p := range c.Partitions {
			res, err := c.C.Fetch(c.Topic, p, c.pos[p], c.MaxBytes)
			if IsCode(err, ErrOffsetOutOfRange) {
				o, err2 := c.C.ListOffsets(c.Topic, p)
				if err2 == nil {
					log.Printf("consumer %s: %s-%d offset %d out of range, resetting to %d",
						c.Group, c.Topic, p, c.pos[p], o.LogStart)
					c.pos[p] = o.LogStart
				}
				continue
			}
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			if len(res.Records) == 0 {
				continue
			}
			next := res.Records[len(res.Records)-1].Offset + 1
			var lag uint64
			if res.HighWatermark > next {
				lag = res.HighWatermark - next
			}
			c.pos[p] = next
			out = append(out, Batch{Partition: p, Records: res.Records, Next: next, Lag: lag})
		}
		if len(out) > 0 {
			return out, nil
		}
		if firstErr != nil {
			return nil, firstErr
		}
		if idle < 50*time.Millisecond {
			idle += 5 * time.Millisecond
		}
		if !sleepCtx(ctx, idle) {
			return nil, ctx.Err()
		}
	}
}

// Commit stores next offsets for the given batches.
func (c *Consumer) Commit(batches []Batch) error {
	for _, b := range batches {
		if err := c.C.CommitOffset(c.Group, c.Topic, b.Partition, b.Next); err != nil {
			return err
		}
	}
	return nil
}

// Rewind moves every partition back to the last committed offsets (after a failed batch).
func (c *Consumer) Rewind(ctx context.Context) error { return c.Start(ctx) }

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
