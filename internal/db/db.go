// Package db opens Postgres and applies the schema. If the TimescaleDB extension is
// installed, readings becomes a hypertable with compression and a 5-minute continuous
// aggregate; on plain Postgres the same names exist as an ordinary table and view.
package db

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/lib/pq"
)

//go:embed schema.sql
var schema string

// DefaultDSN is used when DHAROHAR_DB is not set.
const DefaultDSN = "postgres://dharohar:dharohar@127.0.0.1:5433/dharohar?sslmode=disable"

// DSN returns the database URL from the environment.
func DSN() string {
	if v := os.Getenv("DHAROHAR_DB"); v != "" {
		return v
	}
	return DefaultDSN
}

// Open connects and waits up to 30 s for the database to come up.
func Open(dsn string) (*sql.DB, error) {
	d, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	d.SetMaxOpenConns(16)
	d.SetMaxIdleConns(8)
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = d.PingContext(ctx)
		cancel()
		if err == nil {
			return d, nil
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(time.Second)
	}
}

// Migrate applies the schema and the time-series setup. It is idempotent.
func Migrate(d *sql.DB) error {
	if _, err := d.Exec(`SELECT pg_advisory_lock(424242)`); err != nil {
		return err
	}
	defer d.Exec(`SELECT pg_advisory_unlock(424242)`)
	if _, err := d.Exec(schema); err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	var available bool
	if err := d.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb')`).Scan(&available); err != nil {
		return err
	}
	if available {
		return timescale(d)
	}
	log.Printf("db: TimescaleDB not installed, using plain Postgres (readings_5min is a view)")
	_, err := d.Exec(`
CREATE OR REPLACE VIEW readings_5min AS
SELECT house_id,
       date_bin('5 minutes', ts, TIMESTAMPTZ '2000-01-01') AS bucket,
       avg(water_level_cm) AS water_avg, max(water_level_cm) AS water_max,
       avg(indoor_temp_c) AS indoor_avg, avg(outdoor_temp_c) AS outdoor_avg,
       avg(power_w) AS power_avg, count(*) AS n
FROM readings GROUP BY 1, 2`)
	return err
}

func timescale(d *sql.DB) error {
	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS timescaledb`,
		`SELECT create_hypertable('readings', 'ts', chunk_time_interval => interval '1 day', if_not_exists => true, migrate_data => true)`,
		`ALTER TABLE readings SET (timescaledb.compress, timescaledb.compress_segmentby = 'house_id')`,
		`SELECT add_compression_policy('readings', interval '7 days', if_not_exists => true)`,
		`SELECT add_retention_policy('readings', interval '90 days', if_not_exists => true)`,
		`DROP VIEW IF EXISTS readings_5min`,
		`CREATE MATERIALIZED VIEW IF NOT EXISTS readings_5min WITH (timescaledb.continuous) AS
		 SELECT house_id, time_bucket('5 minutes', ts) AS bucket,
		        avg(water_level_cm) AS water_avg, max(water_level_cm) AS water_max,
		        avg(indoor_temp_c) AS indoor_avg, avg(outdoor_temp_c) AS outdoor_avg,
		        avg(power_w) AS power_avg, count(*) AS n
		 FROM readings GROUP BY 1, 2 WITH NO DATA`,
		`SELECT add_continuous_aggregate_policy('readings_5min', start_offset => interval '1 day',
		        end_offset => interval '5 minutes', schedule_interval => interval '1 minute', if_not_exists => true)`,
		`ALTER MATERIALIZED VIEW readings_5min SET (timescaledb.materialized_only = false)`,
	}
	for _, s := range stmts {
		if _, err := d.Exec(s); err != nil {
			return fmt.Errorf("timescale: %s: %w", s, err)
		}
	}
	log.Printf("db: TimescaleDB hypertable, compression and continuous aggregate ready")
	return nil
}
