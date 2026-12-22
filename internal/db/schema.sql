-- Dharohar Sense schema. Safe to run repeatedly.

CREATE TABLE IF NOT EXISTS houses (
  id          text PRIMARY KEY,
  district    text NOT NULL,
  village     text NOT NULL,
  village_name text NOT NULL,
  design      text NOT NULL,           -- DFH-1, or CTRL for a conventional baseline house
  plinth_cm   real NOT NULL,
  lat         double precision NOT NULL,
  lng         double precision NOT NULL,
  is_control  boolean NOT NULL DEFAULT false,
  phone_e164  text NOT NULL,
  lang        text NOT NULL DEFAULT 'as',
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS houses_village ON houses (village);

-- Raw readings. (house_id, seq) identifies a reading; ts is part of the key because
-- TimescaleDB requires the partitioning column in every unique index.
CREATE TABLE IF NOT EXISTS readings (
  house_id       text        NOT NULL,
  seq            bigint      NOT NULL,
  ts             timestamptz NOT NULL,           -- device clock (event time)
  received_at    timestamptz NOT NULL,           -- gateway clock
  ingested_at    timestamptz NOT NULL DEFAULT now(),
  water_level_cm real        NOT NULL,
  indoor_temp_c  real        NOT NULL,
  outdoor_temp_c real        NOT NULL,
  power_w        real        NOT NULL,
  battery_pct    smallint    NOT NULL,
  PRIMARY KEY (house_id, seq, ts)
);
CREATE INDEX IF NOT EXISTS readings_house_ts ON readings (house_id, ts DESC);
CREATE INDEX IF NOT EXISTS readings_ts ON readings (ts DESC);

CREATE TABLE IF NOT EXISTS rejected_readings (
  id          bigserial PRIMARY KEY,
  house_id    text,
  reason      text NOT NULL,
  raw         text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

-- Alerts produced by the alert engine. alert_id is deterministic, so replaying the
-- same readings after a crash produces the same ids and inserts nothing new.
CREATE TABLE IF NOT EXISTS alerts (
  alert_id    text PRIMARY KEY,
  scope       text NOT NULL,            -- house | village | sensor
  house_id    text,
  village     text NOT NULL,
  district    text NOT NULL,
  from_state  text NOT NULL,
  to_state    text NOT NULL,
  reason      text NOT NULL,
  level_cm    real,
  reading_ts  timestamptz NOT NULL,     -- event time of the reading that triggered it
  received_at timestamptz NOT NULL,     -- when that reading reached the gateway
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_created ON alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS alerts_house ON alerts (house_id, created_at DESC);

-- Alert engine snapshots: state plus the Kestrel offset it covers, written in one
-- transaction so state and position can never disagree.
CREATE TABLE IF NOT EXISTS alert_snapshots (
  engine      text PRIMARY KEY,
  offsets     jsonb NOT NULL,          -- {"partition": next_offset}
  state       bytea NOT NULL,          -- gzip(JSON(engine state))
  updated_at  timestamptz NOT NULL DEFAULT now()
);

-- One row per (alert, recipient). The row is written as 'sending' before the provider
-- is called and 'sent' after, which is what makes SMS delivery idempotent.
CREATE TABLE IF NOT EXISTS sent_alerts (
  alert_id        text NOT NULL,
  recipient       text NOT NULL,
  status          text NOT NULL,       -- sending | sent | suppressed | dead
  attempts        int  NOT NULL DEFAULT 0,
  provider_msg_id text,
  body            text,
  last_error      text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  sent_at         timestamptz,
  PRIMARY KEY (alert_id, recipient)
);
CREATE INDEX IF NOT EXISTS sent_alerts_recipient ON sent_alerts (recipient, sent_at DESC);

-- QR Resilience Passport: an append-only, hash-chained log per house.
CREATE TABLE IF NOT EXISTS passport_entries (
  house_id   text NOT NULL,
  idx        int  NOT NULL,
  kind       text NOT NULL,            -- built | inspection | repair | monsoon_summary | note
  body       jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  prev_hash  text NOT NULL,
  hash       text NOT NULL,
  PRIMARY KEY (house_id, idx)
);

-- Daily Merkle root over every house's latest passport hash.
CREATE TABLE IF NOT EXISTS passport_anchors (
  day        date PRIMARY KEY,
  root       text NOT NULL,
  leaves     int  NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Live alert feed for the dashboard (LISTEN dharohar_alerts).
CREATE OR REPLACE FUNCTION notify_alert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('dharohar_alerts', NEW.alert_id);
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS alerts_notify ON alerts;
CREATE TRIGGER alerts_notify AFTER INSERT ON alerts FOR EACH ROW EXECUTE FUNCTION notify_alert();
