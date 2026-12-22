# Code walkthrough: follow one reading

Read the code in this order. Each step names the file and the function to open.

## 1. A house takes a sample — `cmd/sim`, `internal/simulate`

- `simulate.Sample` computes the water level (`Flood.WaterLevel`: smoothstep rise, hold, linear recede; villages nearer the river flood first via `Spread`), indoor/outdoor temperature (daily sine; Dharohar homes 4 °C cooler than control homes) and power draw.
- `device.sample` stamps `seq` and the device clock (some devices are skewed by 1–5 min) and appends to the on-device buffer. A full buffer drops its oldest unsent reading and records it in the report.
- `link.pump` publishes buffered readings oldest-first with QoS 1, at most `--inflight` unacknowledged per connection, and deletes a reading only when its PUBACK arrives. When an outage starts (`--offline-rate`), in-flight readings are marked `dup` and re-sent later.

## 2. MQTT — `internal/mqtt`

- `packet.go`: MQTT 3.1.1 encoding (fixed header, remaining-length varint, CONNECT/PUBLISH/PUBACK/SUBSCRIBE…) and `Match` for `+`/`#` wildcards.
- `broker.go`: per-session queue + in-flight window. `route` blocks a publisher while a subscriber's queue is full (backpressure instead of dropping). `detach` puts unacknowledged messages back at the front of the queue with DUP set, so a persistent subscriber (the gateway) gets them again after a reconnect.
- `client.go`: `PublishAsync` with an in-flight semaphore; inbound messages are handed to `OnMessage` and acked by the receiver (`Message.Ack`) when it chooses.

## 3. Gateway — `cmd/gateway`

- `onMessage` parses the topic (`dharohar/{district}/{village}/{house}/telemetry`), overwrites `house_id` from the topic (the payload is not trusted), stamps `received_at`, and pushes into the queue of partition `FNV1a(house) % 12`. The push blocks when the queue is full: that stops the MQTT read loop, which fills the broker queue, which delays device PUBACKs, which makes devices buffer.
- `producer` batches up to 500 records or 5 ms per partition, produces with `acks=all`, retries with backoff, and only then calls `Ack()` on every MQTT message in the batch.

## 4. Kestrel — `internal/kestrel`

- `client.go` speaks Kestrel's wire protocol: length-prefixed frames, big-endian, `Produce`, `Fetch` (records in the on-disk format, CRC-checked in `DecodeRecords`), `CommitOffset`, `FetchOffset`, `ListOffsets`.
- `consumer.go`: static partition assignment, committed offsets per group, reset to log start on `OffsetOutOfRange`.

## 5a. Ingest — `cmd/ingest`

`Poll` → decode → `Validate` (physical limits, clock not >10 min in the future) → one `INSERT … SELECT FROM unnest(...) ON CONFLICT DO NOTHING` per batch, rejected rows to `rejected_readings` in the same transaction → commit → then commit Kestrel offsets. Crash anywhere = re-read and deduplicated.

## 5b. Alert engine — `internal/alerting`, `cmd/alerts`

- `Engine.Apply`: duplicate check by `seq`, late-data cut-off, insert into the event-time-sorted window, `evaluate` (thresholds, rate of rise, hysteresis), village counters updated incrementally (`adjust`), `village` rule, `bin` into 1-minute series.
- `advanceMinute`: when event time crosses a minute, records village means and district maxima, then runs the GRU (`internal/forecast`) for wet houses and emits `WARNING_EXPECTED`.
- `Tick`: marks silent sensors OFFLINE (only when the consumer is caught up).
- `cmd/alerts`: publishes alerts to Kestrel `alerts` and the `alerts` table, and every 5 s saves state + offsets in one transaction (`saveSnapshot`). On start, `loadSnapshot` restores both.

## 6. Notifier — `cmd/notifier`, `internal/sms`

`deliver`: claim `(alert_id, recipient)` as `sending` → rate limit → send with retries → after any failure, `Lookup` the idempotency key before re-sending → mark `sent` / `dead`. A row found in `sending` at startup is resolved by lookup (or, without lookup, re-sent only for DANGER).

## 7. API, dashboard, passport — `cmd/api`, `internal/passport`

- `/api/stream` relays Postgres `NOTIFY dharohar_alerts` (a trigger on `alerts`) as server-sent events.
- `passport.Next` / `Verify` / `MerkleRoot`: hash chain per house, daily Merkle root over every chain head. `passportAppend` takes an advisory lock per house so two writers cannot fork a chain.

## 8. Checking it all — `cmd/checker`, `scripts/chaos.sh`

The simulator writes which `seq` numbers each house generated, dropped, or still held. The checker compares that with the database, checks every house's alert history is a consistent chain, and compares provider-side SMS deliveries with `sent` rows.

## 9. ML — `ml/`, `cmd/gendata`, `internal/forecast`

`gendata` → `train_forecast.py` (baselines, GBM, GRU, event-level evaluation, export with test vectors) → `internal/forecast/gru.go` (same equations in Go, `TestMatchesPyTorch`) → `alerting.Engine.Model`.
