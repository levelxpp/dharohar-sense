// Command sim simulates a fleet of Dharohar homes publishing telemetry over MQTT.
//
// Each home behaves like a real device: it samples every --interval, keeps readings in
// a bounded on-device buffer, publishes them with QoS 1 and deletes them only when the
// broker acknowledges. When its network drops (--offline-rate) the backlog grows and is
// uploaded, oldest first, on reconnect — so the pipeline sees late, out-of-order and
// duplicated (DUP re-sent) readings, exactly like the field. Some devices also have a
// wrong clock (--skew-frac).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/fleet"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/mqtt"
	"github.com/levelxpp/dharohar-sense/internal/simulate"
	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

type msg struct {
	seq     uint64
	payload []byte
	res     <-chan error // nil = not in flight
	dup     bool
}

type device struct {
	h        fleet.House
	topic    string
	seq      uint64
	firstSeq uint64
	skew     time.Duration
	next     time.Time
	buf      []*msg
	dropped  []uint64
	battery  float64
}

type link struct {
	id           int
	devs         []*device
	conn         *mqtt.Client
	offlineUntil time.Time
	nextDial     time.Time
	inflight     int
}

var (
	generated = metrics.NewCounter("sim_readings_generated_total", "readings sampled by devices")
	acked     = metrics.NewCounter("sim_readings_acked_total", "readings acknowledged by the broker")
	resent    = metrics.NewCounter("sim_readings_resent_total", "readings re-sent after a lost connection (DUP)")
	droppedC  = metrics.NewCounter("sim_readings_dropped_total", "readings dropped because the device buffer was full")
	outages   = metrics.NewCounter("sim_outages_total", "network outages started")
)

func main() {
	broker := flag.String("broker", cli.Env("MQTT_ADDR", "127.0.0.1:1883"), "MQTT broker")
	houses := flag.Int("houses", 1000, "number of homes")
	perConn := flag.Int("houses-per-conn", 1, "homes sharing one MQTT connection (1 = every home is its own device)")
	interval := flag.Duration("interval", 30*time.Second, "sampling interval per home")
	duration := flag.Duration("duration", 0, "stop after this long (0 = run until Ctrl-C)")
	offlineRate := flag.Float64("offline-rate", 0.05, "fraction of time a device's network is down")
	outageMean := flag.Duration("outage-mean", 5*time.Minute, "mean length of an outage")
	skewFrac := flag.Float64("skew-frac", 0.05, "fraction of devices whose clock is off by 1-5 minutes")
	bufCap := flag.Int("buffer", 2000, "readings a device can hold while offline")
	window := flag.Int("inflight", 32, "unacknowledged publishes per connection")
	floodV := flag.String("flood", "", "comma-separated village ids that flood, e.g. V03,V04 (empty = no flood)")
	floodIn := flag.Duration("flood-start", 2*time.Minute, "flood starts this long after the sim starts")
	floodRise := flag.Duration("flood-rise", 20*time.Minute, "time to peak")
	floodHold := flag.Duration("flood-hold", 15*time.Minute, "time at peak")
	floodRecede := flag.Duration("flood-recede", 30*time.Minute, "time to drain")
	floodPeak := flag.Float64("flood-peak", 120, "peak depth (cm) on the river bank")
	floodSpread := flag.Duration("flood-spread", 2*time.Minute, "extra delay per km from the river")
	seed := flag.Int64("seed", 1, "fleet seed (must match the db seed)")
	backfill := flag.Duration("backfill", 0, "devices start this long in the past and upload the stored backlog at once (e.g. 70m gives the forecaster its 60-minute history immediately)")
	report := flag.String("report", "sim-report.json", "write per-house sequence report here on exit")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9105"), "metrics address")
	flag.Parse()
	metrics.Serve(*metricsAddr)

	start := time.Now()
	var flood *simulate.Flood
	if *floodV != "" {
		flood = &simulate.Flood{Villages: map[string]bool{}, Start: start.Add(*floodIn), Rise: *floodRise,
			Hold: *floodHold, Recede: *floodRecede, PeakCM: *floodPeak, Spread: *floodSpread}
		for _, v := range strings.Split(*floodV, ",") {
			flood.Villages[strings.TrimSpace(v)] = true
		}
		log.Printf("flood in %v starting %s", *floodV, flood.Start.Format(time.TimeOnly))
	}

	// Sequence numbers survive restarts on a real device (kept in flash). Here they start
	// from the wall clock, so a restarted simulator never reuses a (house, seq) pair.
	seqBase := uint64(start.UnixMilli())
	rng := rand.New(rand.NewSource(*seed + 99))
	fl := fleet.Generate(*houses, *seed)
	var links []*link
	for i, h := range fl {
		d := &device{h: h, topic: telemetry.Topic(h.Village.District, h.Village.ID, h.ID), seq: seqBase,
			firstSeq: seqBase + 1, battery: 70 + rng.Float64()*30,
			next: start.Add(-*backfill).Add(time.Duration(rng.Int63n(int64(*interval))))}
		if rng.Float64() < *skewFrac {
			d.skew = time.Duration(rng.Intn(240)+60) * time.Second
			if rng.Intn(2) == 0 {
				d.skew = -d.skew
			}
		}
		if i%*perConn == 0 {
			links = append(links, &link{id: len(links)})
		}
		l := links[len(links)-1]
		l.devs = append(l.devs, d)
	}
	log.Printf("simulating %d homes on %d connections, every %s (backfill %s)", len(fl), len(links), *interval, *backfill)

	ctx, cancel := context.WithCancel(cli.SignalContext())
	defer cancel()
	if *duration > 0 {
		time.AfterFunc(*duration, func() { log.Printf("duration reached"); cancel() })
	}
	var wg sync.WaitGroup
	var connected atomic.Int64
	metrics.NewGauge("sim_connected", "connected devices/links", func() float64 { return float64(connected.Load()) })
	for _, l := range links {
		wg.Add(1)
		go func(l *link) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(l.id) + *seed*1000))
			// Outage start rate so that the long-run offline fraction is offlineRate.
			lambda := 0.0
			if *offlineRate > 0 && *offlineRate < 1 {
				lambda = *offlineRate / (outageMean.Seconds() * (1 - *offlineRate))
			}
			tick := 100 * time.Millisecond
			t := time.NewTicker(tick)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					if l.conn != nil {
						l.conn.Close()
					}
					return
				case <-t.C:
				}
				now := time.Now()
				for _, d := range l.devs {
					for !now.Before(d.next) {
						d.sample(d.next, flood, r, *bufCap)
						d.next = d.next.Add(*interval)
					}
				}
				// Network weather.
				if now.Before(l.offlineUntil) {
					continue
				}
				if lambda > 0 && r.Float64() < lambda*tick.Seconds() {
					l.offlineUntil = now.Add(time.Duration(r.ExpFloat64() * float64(*outageMean)))
					outages.Inc()
					if l.conn != nil {
						l.drop()
						connected.Add(-1)
					}
					continue
				}
				if l.conn != nil {
					select {
					case <-l.conn.Done():
						l.drop()
						connected.Add(-1)
					default:
					}
				}
				if l.conn == nil {
					if now.Before(l.nextDial) {
						continue
					}
					c, err := mqtt.Connect(mqtt.Options{Addr: *broker, ClientID: fmt.Sprintf("dev-%d", l.id),
						CleanSession: true, KeepAlive: 60 * time.Second, MaxInflight: *window})
					if err != nil {
						l.nextDial = now.Add(time.Duration(1+r.Intn(4)) * time.Second)
						continue
					}
					l.conn = c
					connected.Add(1)
				}
				l.pump(*window)
			}
		}(l)
	}
	<-ctx.Done()
	wg.Wait()
	os.Exit(writeReport(*report, links))
}

func (d *device) sample(at time.Time, flood *simulate.Flood, r *rand.Rand, bufCap int) {
	d.seq++
	water, in, out, pw := simulate.Sample(d.h, flood, at, r)
	d.battery -= 0.002
	if d.battery < 20 {
		d.battery = 100 // solar top-up
	}
	rd := telemetry.Reading{HouseID: d.h.ID, Seq: d.seq, TS: at.Add(d.skew).UTC().Truncate(time.Millisecond),
		WaterLevelCM: water, IndoorC: in, OutdoorC: out, PowerW: pw, BatteryPct: int(d.battery), FW: "1.2.0"}
	payload, _ := json.Marshal(rd)
	generated.Inc()
	if len(d.buf) >= bufCap {
		// Drop the oldest reading that is not in flight.
		for i, m := range d.buf {
			if m.res == nil {
				d.dropped = append(d.dropped, m.seq)
				d.buf = append(d.buf[:i], d.buf[i+1:]...)
				droppedC.Inc()
				break
			}
		}
	}
	d.buf = append(d.buf, &msg{seq: d.seq, payload: payload})
}

// drop forgets the connection; in-flight readings stay buffered and are re-sent as DUP.
func (l *link) drop() {
	if l.conn != nil {
		l.conn.Close()
	}
	l.conn = nil
	l.inflight = 0
	for _, d := range l.devs {
		for _, m := range d.buf {
			if m.res != nil {
				m.res = nil
				m.dup = true
			}
		}
	}
}

// pump collects acknowledgements and publishes buffered readings, oldest first.
func (l *link) pump(window int) {
	for _, d := range l.devs {
		keep := d.buf[:0]
		for _, m := range d.buf {
			if m.res != nil {
				select {
				case err := <-m.res:
					l.inflight--
					if err == nil {
						acked.Inc()
						continue // delivered: delete from the device
					}
					m.res, m.dup = nil, true
				default:
				}
			}
			keep = append(keep, m)
		}
		for i := len(keep); i < len(d.buf); i++ {
			d.buf[i] = nil
		}
		d.buf = keep
	}
	for _, d := range l.devs {
		for _, m := range d.buf {
			if l.inflight >= window {
				return
			}
			if m.res == nil {
				if m.dup {
					resent.Inc()
				}
				m.res = l.conn.PublishAsync(d.topic, m.payload, 1, m.dup)
				l.inflight++
			}
		}
	}
}

type houseReport struct {
	FirstSeq    uint64   `json:"first_seq"`
	LastSeq     uint64   `json:"last_seq"`
	Pending     int      `json:"pending"` // still on the device when the sim stopped
	Dropped     []uint64 `json:"dropped,omitempty"`
	PendingSeqs []uint64 `json:"pending_seqs,omitempty"`
}

func writeReport(path string, links []*link) int {
	out := map[string]houseReport{}
	for _, l := range links {
		for _, d := range l.devs {
			hr := houseReport{FirstSeq: d.firstSeq, LastSeq: d.seq, Dropped: d.dropped}
			for _, m := range d.buf {
				hr.Pending++
				hr.PendingSeqs = append(hr.PendingSeqs, m.seq)
			}
			out[d.h.ID] = hr
		}
	}
	b, _ := json.Marshal(out)
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Printf("report: %v", err)
		return 1
	}
	log.Printf("generated=%d acked=%d resent=%d dropped=%d outages=%d; report written to %s",
		generated.Value(), acked.Value(), resent.Value(), droppedC.Value(), outages.Value(), path)
	return 0
}
