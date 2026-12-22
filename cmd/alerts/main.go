// Command alerts runs the flood alert engine.
//
// It reads telemetry from Kestrel in its own consumer group (independent of ingest, so
// a slow database never delays an alert), feeds the per-house state machines, and
// publishes every state change to the Kestrel "alerts" topic and the alerts table.
//
// Crash safety: every few seconds the engine state and the Kestrel offsets it covers are
// saved in ONE database transaction. On restart both are restored together and the
// readings after the snapshot are replayed. Replayed readings produce the same alert ids
// (ids come from the triggering reading), so nothing downstream is sent twice.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"io"
	"log"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/levelxpp/dharohar-sense/internal/alerting"
	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/db"
	"github.com/levelxpp/dharohar-sense/internal/forecast"
	"github.com/levelxpp/dharohar-sense/internal/kestrel"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

var (
	readings   = metrics.NewCounter("alerts_readings_total", "readings evaluated")
	emitted    = metrics.NewCounter("alerts_emitted_total", "alerts produced (including replays)")
	snapshots  = metrics.NewCounter("alerts_snapshots_total", "state snapshots saved")
	detectLat  = metrics.NewHistogram("alerts_detect_seconds", "gateway receive to alert published", metrics.LatencyBuckets)
	snapBytes  atomic.Int64
	lag        atomic.Int64
	engineStat atomic.Pointer[alerting.Stats]
)

func main() {
	kaddr := flag.String("kestrel", cli.Env("KESTREL_ADDR", "127.0.0.1:9092"), "Kestrel leader")
	name := flag.String("name", "engine-1", "engine name (snapshot key)")
	snapEvery := flag.Duration("snapshot-every", 5*time.Second, "how often to save state")
	tickEvery := flag.Duration("tick", 15*time.Second, "how often to look for silent sensors")
	offline := flag.Duration("offline-after", 15*time.Minute, "no reading for this long = sensor offline")
	useModel := flag.Bool("forecast", true, "run the GRU flood forecaster (early WARNING_EXPECTED alerts)")
	modelPath := flag.String("model", "", "forecast model JSON (default: the one compiled in)")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9103"), "metrics address")
	flag.Parse()
	metrics.Serve(*metricsAddr)
	metrics.NewGauge("alerts_lag", "telemetry records behind", func() float64 { return float64(lag.Load()) })
	metrics.NewGauge("alerts_snapshot_bytes", "size of the last snapshot", func() float64 { return float64(snapBytes.Load()) })
	metrics.NewGauge("alerts_duplicates_total", "duplicate readings ignored", func() float64 {
		if s := engineStat.Load(); s != nil {
			return float64(s.Duplicates)
		}
		return 0
	})
	ctx := cli.SignalContext()

	d, err := db.Open(db.DSN())
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Migrate(d); err != nil {
		log.Fatal(err)
	}
	kc := kestrel.New(*kaddr)
	if err := cli.EnsureTopics(ctx, kc, 12, 3); err != nil {
		return
	}
	// The village rule needs every house of a village in one engine, and readings are
	// partitioned by house, so one engine reads all partitions. It evaluates a reading in
	// well under a microsecond, so this is not the bottleneck (see BenchmarkApply).
	parts, err := cli.Partitions(ctx, "all", kc, cli.TopicTelemetry)
	if err != nil {
		return
	}
	cons := &kestrel.Consumer{C: kc, Group: "alerting", Topic: cli.TopicTelemetry, Partitions: parts, MaxBytes: 2 << 20}
	if err := cons.Start(ctx); err != nil {
		return
	}
	rules := alerting.DefaultRules()
	rules.OfflineAfter = *offline
	eng := alerting.New(rules)
	if *useModel {
		var m *forecast.Model
		if *modelPath != "" {
			m, err = forecast.Load(*modelPath)
		} else {
			m, err = forecast.Default()
		}
		if err != nil {
			log.Fatalf("forecast model: %v", err)
		}
		eng.Model, eng.History = m, m.History
		log.Printf("forecaster: GRU(hidden=%d), %d min history, horizons %v min", m.Hidden, m.History, m.Horizons)
	}
	metrics.NewGauge("alerts_forecasts_total", "forecaster inferences", func() float64 {
		if s := engineStat.Load(); s != nil {
			return float64(s.Forecasts)
		}
		return 0
	})
	metrics.NewGauge("alerts_forecast_avg_microseconds", "mean forecaster inference time", func() float64 {
		if s := engineStat.Load(); s != nil && s.Forecasts > 0 {
			return float64(s.ForecastNanos) / float64(s.Forecasts) / 1000
		}
		return 0
	})
	if st, offs, ok, err := loadSnapshot(d, *name); err != nil {
		log.Fatalf("load snapshot: %v", err)
	} else if ok {
		eng.Restore(st)
		for p, off := range offs {
			cons.Seek(p, off)
		}
		log.Printf("restored %d houses from snapshot, resuming at %v", len(st.Houses), offs)
	}
	producer := kestrel.New(*kaddr)
	log.Printf("alert engine %q consuming %d partitions", *name, len(parts))

	lastSnap, lastTick := time.Now(), time.Now()
	var pending []alerting.Alert
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		batches, err := cons.Poll(pctx)
		cancel()
		if err != nil && ctx.Err() == nil && err != context.DeadlineExceeded {
			log.Printf("poll: %v", err)
			time.Sleep(500 * time.Millisecond)
		}
		var behind uint64
		for _, b := range batches {
			behind += b.Lag
			for _, rec := range b.Records {
				r, err := telemetry.Decode(rec.Value)
				if err != nil || r.Validate(time.Now()) != nil {
					continue // ingest records it as rejected; it cannot drive alerts
				}
				readings.Inc()
				pending = append(pending, eng.Apply(r, r.Village, r.District)...)
			}
		}
		lag.Store(int64(behind))
		// Silence only means something once we have caught up with the log.
		if behind == 0 && time.Since(lastTick) >= *tickEvery {
			pending = append(pending, eng.Tick(time.Now())...)
			lastTick = time.Now()
		}
		if len(pending) > 0 {
			if err := publish(ctx, d, producer, pending); err != nil {
				log.Printf("publish alerts: %v (will retry)", err)
				continue // keep pending; state already includes them, ids are stable
			}
			pending = pending[:0]
		}
		st := eng.Stats
		engineStat.Store(&st)
		if time.Since(lastSnap) >= *snapEvery && len(pending) == 0 {
			if err := saveSnapshot(d, *name, eng.S, cons, parts); err != nil {
				log.Printf("snapshot: %v", err)
			} else {
				snapshots.Inc()
				_ = cons.Commit(positions(cons, parts)) // for lag dashboards only
				lastSnap = time.Now()
			}
		}
	}
}

func positions(c *kestrel.Consumer, parts []uint32) []kestrel.Batch {
	out := make([]kestrel.Batch, len(parts))
	for i, p := range parts {
		out[i] = kestrel.Batch{Partition: p, Next: c.Position(p)}
	}
	return out
}

func publish(ctx context.Context, d *sql.DB, kc *kestrel.Client, alerts []alerting.Alert) error {
	recs := make([]kestrel.Record, 0, len(alerts))
	for _, a := range alerts {
		v, _ := json.Marshal(a)
		key := a.Village
		recs = append(recs, kestrel.Record{Key: []byte(key), Value: v})
	}
	// One produce per partition so a village's alerts stay ordered.
	byPart := map[uint32][]kestrel.Record{}
	for i, r := range recs {
		p := kestrel.PartitionFor(alerts[i].Village, 3)
		byPart[p] = append(byPart[p], r)
	}
	for p, rs := range byPart {
		if _, _, err := kc.Produce(cli.TopicAlerts, int32(p), kestrel.AcksAll, rs); err != nil {
			return err
		}
	}
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO alerts (alert_id, scope, house_id, village, district, from_state, to_state,
		reason, level_cm, reading_ts, received_at) VALUES ($1,$2,NULLIF($3,''),$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING`)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, a := range alerts {
		if _, err := stmt.ExecContext(ctx, a.ID, a.Scope, a.HouseID, a.Village, a.District, a.From, a.To,
			a.Reason, a.LevelCM, a.ReadingTS, a.ReceivedAt); err != nil {
			return err
		}
		detectLat.Observe(now.Sub(a.ReceivedAt).Seconds())
	}
	emitted.Add(int64(len(alerts)))
	return tx.Commit()
}

func saveSnapshot(d *sql.DB, name string, st alerting.State, c *kestrel.Consumer, parts []uint32) error {
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err := json.NewEncoder(zw).Encode(st); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	offs := map[string]uint64{}
	for _, p := range parts {
		offs[strconv.Itoa(int(p))] = c.Position(p)
	}
	ob, _ := json.Marshal(offs)
	snapBytes.Store(int64(buf.Len()))
	_, err := d.Exec(`INSERT INTO alert_snapshots (engine, offsets, state, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (engine) DO UPDATE SET offsets = EXCLUDED.offsets, state = EXCLUDED.state, updated_at = now()`,
		name, string(ob), buf.Bytes())
	return err
}

func loadSnapshot(d *sql.DB, name string) (alerting.State, map[uint32]uint64, bool, error) {
	var st alerting.State
	var ob []byte
	var blob []byte
	err := d.QueryRow(`SELECT offsets, state FROM alert_snapshots WHERE engine = $1`, name).Scan(&ob, &blob)
	if err == sql.ErrNoRows {
		return st, nil, false, nil
	}
	if err != nil {
		return st, nil, false, err
	}
	zr, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		return st, nil, false, err
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		return st, nil, false, err
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return st, nil, false, err
	}
	var offs map[string]uint64
	if err := json.Unmarshal(ob, &offs); err != nil {
		return st, nil, false, err
	}
	out := map[uint32]uint64{}
	for k, v := range offs {
		p, _ := strconv.Atoi(k)
		out[uint32(p)] = v
	}
	return st, out, true, nil
}
