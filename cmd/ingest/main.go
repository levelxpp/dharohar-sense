// Command ingest moves readings from Kestrel into Postgres/TimescaleDB.
//
// Delivery is at-least-once (offsets are committed only after the database commit),
// and writes are idempotent ((house_id, seq, ts) primary key + ON CONFLICT DO NOTHING),
// so every reading is stored exactly once even across crashes, retries and re-sends.
// Invalid readings are kept in rejected_readings with the reason, never silently lost.
package main

import (
	"context"
	"database/sql"
	"flag"
	"log"
	"sync/atomic"
	"time"

	"github.com/lib/pq"

	"github.com/levelxpp/dharohar-sense/internal/cli"
	"github.com/levelxpp/dharohar-sense/internal/db"
	"github.com/levelxpp/dharohar-sense/internal/kestrel"
	"github.com/levelxpp/dharohar-sense/internal/metrics"
	"github.com/levelxpp/dharohar-sense/internal/telemetry"
)

var (
	inserted   = metrics.NewCounter("ingest_inserted_total", "readings written")
	duplicates = metrics.NewCounter("ingest_duplicates_total", "readings already stored (redelivery, retry)")
	rejected   = metrics.NewCounter("ingest_rejected_total", "readings that failed validation")
	dbErrors   = metrics.NewCounter("ingest_db_errors_total", "failed database writes (batch retried)")
	writeLat   = metrics.NewHistogram("ingest_write_seconds", "database write per batch", metrics.LatencyBuckets)
	e2eLat     = metrics.NewHistogram("ingest_latency_seconds", "gateway receive to database commit", metrics.LatencyBuckets)
)

var lagGauge atomic.Int64

type row struct {
	r   *telemetry.Reading
	raw []byte
}

func main() {
	kaddr := flag.String("kestrel", cli.Env("KESTREL_ADDR", "127.0.0.1:9092"), "Kestrel leader")
	group := flag.String("group", "ingest", "consumer group")
	partSpec := flag.String("partitions", "all", "partitions to consume, e.g. 0-5 (run several processes to scale)")
	maxRows := flag.Int("batch", 5000, "max rows per database transaction")
	metricsAddr := flag.String("metrics", cli.Env("METRICS_ADDR", ":9102"), "metrics address")
	flag.Parse()
	metrics.Serve(*metricsAddr)
	metrics.NewGauge("ingest_lag", "records behind the high watermark", func() float64 { return float64(lagGauge.Load()) })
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
	parts, err := cli.Partitions(ctx, *partSpec, kc, cli.TopicTelemetry)
	if err != nil {
		log.Fatal(err)
	}
	cons := &kestrel.Consumer{C: kc, Group: *group, Topic: cli.TopicTelemetry, Partitions: parts, MaxBytes: 2 << 20}
	if err := cons.Start(ctx); err != nil {
		return
	}
	log.Printf("ingest: consuming %s partitions %v as group %q", cli.TopicTelemetry, parts, *group)

	var bo cli.Backoff
	bo.Min, bo.Max = 200*time.Millisecond, 10*time.Second
	for ctx.Err() == nil {
		batches, err := cons.Poll(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("poll: %v", err)
				bo.Sleep(ctx)
			}
			continue
		}
		var lag uint64
		var rows []row
		for _, b := range batches {
			lag += b.Lag
			for _, rec := range b.Records {
				r, err := telemetry.Decode(rec.Value)
				if err != nil {
					rows = append(rows, row{raw: rec.Value})
					continue
				}
				rows = append(rows, row{r: r, raw: rec.Value})
			}
		}
		lagGauge.Store(int64(lag))
		for ctx.Err() == nil {
			if err := write(ctx, d, rows, *maxRows); err != nil {
				dbErrors.Inc()
				log.Printf("db write failed: %v (retrying the same batch)", err)
				bo.Sleep(ctx)
				continue
			}
			break
		}
		if ctx.Err() != nil {
			return // not committed: these records are read again on restart
		}
		bo.Reset()
		for ctx.Err() == nil {
			if err := cons.Commit(batches); err != nil {
				// Safe to retry; if we crash instead, the rows are re-read and deduplicated.
				log.Printf("commit offsets: %v", err)
				bo.Sleep(ctx)
				continue
			}
			break
		}
	}
}

func write(ctx context.Context, d *sql.DB, rows []row, maxRows int) error {
	now := time.Now().UTC()
	for start := 0; start < len(rows); start += maxRows {
		end := min(start+maxRows, len(rows))
		if err := writeChunk(ctx, d, rows[start:end], now); err != nil {
			return err
		}
	}
	return nil
}

func writeChunk(ctx context.Context, d *sql.DB, rows []row, now time.Time) error {
	var (
		house                    []string
		seq                      []int64
		ts, recv                 []string
		recvT                    []time.Time
		water, in, out, pw       []float64
		bat                      []int64
		rejHouse, rejWhy, rejRaw []string
		oldest                   time.Time
	)
	for _, x := range rows {
		if x.r == nil {
			rejHouse, rejWhy, rejRaw = append(rejHouse, ""), append(rejWhy, "invalid JSON"), append(rejRaw, string(x.raw))
			continue
		}
		r := x.r
		if err := r.Validate(now); err != nil {
			rejHouse, rejWhy, rejRaw = append(rejHouse, r.HouseID), append(rejWhy, err.Error()), append(rejRaw, string(x.raw))
			continue
		}
		if r.ReceivedAt.IsZero() {
			r.ReceivedAt = now
		}
		house = append(house, r.HouseID)
		seq = append(seq, int64(r.Seq))
		ts = append(ts, r.TS.UTC().Format(time.RFC3339Nano))
		recv = append(recv, r.ReceivedAt.UTC().Format(time.RFC3339Nano))
		recvT = append(recvT, r.ReceivedAt)
		water = append(water, r.WaterLevelCM)
		in = append(in, r.IndoorC)
		out = append(out, r.OutdoorC)
		pw = append(pw, r.PowerW)
		bat = append(bat, int64(r.BatteryPct))
		if oldest.IsZero() || r.ReceivedAt.Before(oldest) {
			oldest = r.ReceivedAt
		}
	}
	t := time.Now()
	tx, err := d.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var n int64
	if len(house) > 0 {
		// One statement for the whole batch: arrays are unnested server-side.
		res, err := tx.ExecContext(ctx, `
INSERT INTO readings (house_id, seq, ts, received_at, water_level_cm, indoor_temp_c, outdoor_temp_c, power_w, battery_pct)
SELECT * FROM unnest($1::text[], $2::bigint[], $3::timestamptz[], $4::timestamptz[],
                     $5::real[], $6::real[], $7::real[], $8::real[], $9::smallint[])
ON CONFLICT DO NOTHING`,
			pq.Array(house), pq.Array(seq), pq.Array(ts), pq.Array(recv),
			pq.Array(water), pq.Array(in), pq.Array(out), pq.Array(pw), pq.Array(bat))
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
	}
	if len(rejRaw) > 0 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO rejected_readings (house_id, reason, raw)
SELECT NULLIF(h, ''), w, r FROM unnest($1::text[], $2::text[], $3::text[]) AS x(h, w, r)`,
			pq.Array(rejHouse), pq.Array(rejWhy), pq.Array(rejRaw)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	done := time.Now()
	writeLat.Observe(done.Sub(t).Seconds())
	for _, r := range recvT {
		e2eLat.Observe(done.Sub(r).Seconds())
	}
	inserted.Add(n)
	duplicates.Add(int64(len(house)) - n)
	rejected.Add(int64(len(rejRaw)))
	return nil
}
