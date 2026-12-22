// Command gateway bridges MQTT to Kestrel.
//
// It subscribes to every house's telemetry with a persistent QoS 1 session and only
// sends PUBACK to the broker after Kestrel has durably stored the reading (acks=all).
// If the gateway crashes, unacknowledged readings are redelivered by the broker; if
// Kestrel is slow or down, the bounded queues fill, the gateway stops reading from
// MQTT, the broker's queue fills, and finally devices buffer on their own flash.
// Nothing is dropped along the way; it is held at the cheapest place to hold it.
//
// Readings are batched per partition (key = house_id, same hash as Kestrel), so one
// house's readings always land in one partition in order.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/kestrel"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/mqtt"
	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

type item struct {
	msg *mqtt.Message
	rec kestrel.Record
	at  time.Time
}

var (
	received   = metrics.NewCounter("gateway_received_total", "readings received from MQTT")
	produced   = metrics.NewCounter("gateway_produced_total", "readings stored in Kestrel")
	badPayload = metrics.NewCounter("gateway_unparseable_total", "payloads forwarded raw because they were not valid JSON")
	prodErrors = metrics.NewCounter("gateway_produce_errors_total", "failed produce attempts (retried)")
	batchSize  = metrics.NewHistogram("gateway_batch_size", "records per produce request", []float64{1, 10, 50, 100, 250, 500, 1000})
	prodLat    = metrics.NewHistogram("gateway_produce_seconds", "Kestrel produce latency (acks=all)", metrics.LatencyBuckets)
	queueLat   = metrics.NewHistogram("gateway_queue_seconds", "time from MQTT receive to Kestrel ack", metrics.LatencyBuckets)
)

func main() {
	broker := flag.String("mqtt", cli.Env("MQTT_ADDR", "127.0.0.1:1883"), "MQTT broker")
	kaddr := flag.String("kestrel", cli.Env("KESTREL_ADDR", "127.0.0.1:9092"), "Kestrel leader")
	clientID := flag.String("client-id", "gateway-1", "MQTT client id (persistent session)")
	parts := flag.Uint("partitions", 12, "telemetry partitions (created if missing)")
	maxBatch := flag.Int("batch", 500, "max records per produce")
	linger := flag.Duration("linger", 5*time.Millisecond, "max wait to fill a batch")
	queueCap := flag.Int("queue", 20000, "readings held in memory per partition before MQTT reading pauses")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9101"), "metrics address")
	flag.Parse()
	metrics.Serve(*metricsAddr)
	ctx := cli.SignalContext()

	admin := kestrel.New(*kaddr)
	if err := cli.EnsureTopics(ctx, admin, uint32(*parts), 3); err != nil {
		return
	}
	n := uint32(*parts)
	queues := make([]chan item, n)
	var depth atomic.Int64
	metrics.NewGauge("gateway_queue_depth", "readings waiting for Kestrel", func() float64 { return float64(depth.Load()) })
	var wg sync.WaitGroup
	for p := uint32(0); p < n; p++ {
		queues[p] = make(chan item, *queueCap)
		wg.Add(1)
		go func(p uint32) {
			defer wg.Done()
			producer(ctx, kestrel.New(*kaddr), p, queues[p], *maxBatch, *linger, &depth)
		}(p)
	}

	onMessage := func(m *mqtt.Message) {
		received.Inc()
		district, village, house, ok := telemetry.ParseTopic(m.Topic)
		if !ok {
			_ = m.Ack() // not ours; nothing to store
			return
		}
		now := time.Now().UTC()
		value := m.Payload
		var r telemetry.Reading
		if err := json.Unmarshal(m.Payload, &r); err == nil {
			r.HouseID = house // the topic is authenticated by the broker; the payload is not
			r.ReceivedAt = now
			r.Village, r.District = village, district
			value, _ = json.Marshal(&r)
		} else {
			badPayload.Inc() // ingest will record it as rejected
		}
		p := kestrel.PartitionFor(house, n)
		depth.Add(1)
		// Blocks when the queue is full: this is the backpressure path.
		select {
		case queues[p] <- item{msg: m, rec: kestrel.Record{Key: []byte(house), Value: value}, at: now}:
		case <-ctx.Done():
		}
	}

	go func() {
		var bo cli.Backoff
		bo.Min, bo.Max = 500*time.Millisecond, 10*time.Second
		for ctx.Err() == nil {
			c, err := mqtt.Connect(mqtt.Options{Addr: *broker, ClientID: *clientID, CleanSession: false,
				KeepAlive: 30 * time.Second, OnMessage: onMessage})
			if err != nil {
				log.Printf("mqtt connect: %v", err)
				bo.Sleep(ctx)
				continue
			}
			if err := c.Subscribe(1, telemetry.TopicFilter); err != nil {
				log.Printf("mqtt subscribe: %v", err)
				c.Close()
				bo.Sleep(ctx)
				continue
			}
			bo.Reset()
			log.Printf("gateway: subscribed to %s on %s (session present: %v)", telemetry.TopicFilter, *broker, c.SessionPresent)
			select {
			case <-c.Done():
				log.Printf("mqtt connection lost: %v", c.Err())
			case <-ctx.Done():
				c.Close()
			}
		}
	}()
	<-ctx.Done()
	wg.Wait()
}

func producer(ctx context.Context, c *kestrel.Client, p uint32, in <-chan item, maxBatch int, linger time.Duration, depth *atomic.Int64) {
	batch := make([]item, 0, maxBatch)
	recs := make([]kestrel.Record, 0, maxBatch)
	var bo cli.Backoff
	bo.Min, bo.Max = 50*time.Millisecond, 5*time.Second
	for {
		batch = batch[:0]
		select {
		case it := <-in:
			batch = append(batch, it)
		case <-ctx.Done():
			return
		}
		deadline := time.NewTimer(linger)
	fill:
		for len(batch) < maxBatch {
			select {
			case it := <-in:
				batch = append(batch, it)
			case <-deadline.C:
				break fill
			}
		}
		deadline.Stop()
		recs = recs[:0]
		for _, it := range batch {
			recs = append(recs, it.rec)
		}
		for {
			t := time.Now()
			_, _, err := c.Produce(cli.TopicTelemetry, int32(p), kestrel.AcksAll, recs)
			if err == nil {
				prodLat.Observe(time.Since(t).Seconds())
				break
			}
			prodErrors.Inc()
			if !kestrel.Retriable(err) {
				log.Printf("partition %d: produce failed permanently: %v (batch of %d kept for retry)", p, err, len(recs))
			} else {
				log.Printf("partition %d: produce: %v (retrying)", p, err)
			}
			if !bo.Sleep(ctx) {
				return // not acked: the broker will redeliver after restart
			}
		}
		bo.Reset()
		batchSize.Observe(float64(len(batch)))
		now := time.Now()
		for _, it := range batch {
			_ = it.msg.Ack() // only now may the broker forget the reading
			queueLat.Observe(now.Sub(it.at).Seconds())
		}
		produced.Add(int64(len(batch)))
		depth.Add(-int64(len(batch)))
	}
}
