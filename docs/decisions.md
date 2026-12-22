# Design decisions

One line of "why" for every choice an interviewer is likely to poke at.

## Data path

| Decision | Why | What it costs |
|---|---|---|
| MQTT QoS 1 from devices | Delivery survives flaky rural networks; QoS 2's 4-way handshake is too heavy for a battery device | Duplicates are possible, so everything downstream must be idempotent |
| Device keeps a reading until PUBACK | The device's flash is the cheapest place to hold data while the network is down | A bounded buffer (5,000 readings ≈ 14 h at 10 s): beyond that, oldest readings are dropped and counted |
| `seq` per device, persisted across restarts | `(house_id, seq)` is a natural idempotency key | Device firmware must store it in flash |
| Gateway acks MQTT only after Kestrel `acks=all` | Nothing is "accepted" until it is on 2 replicas | One extra round trip per batch (batched, so cheap) |
| Partition key = `house_id` | Readings of one house stay ordered in one partition; load spreads evenly even when one village floods | The village rule needs every house of a village, so a single alert engine reads all partitions |
| Kestrel instead of Kafka | It is my own broker: replay, partitions, replication, consumer offsets; the project exercises it for real | Failover is manual; consumer groups are static (no rebalancing) |
| Two consumer groups on one topic (`ingest`, `alerting`) | A slow database can never delay a flood alert | Data is read twice (cheap) |
| Ingest: at-least-once + `ON CONFLICT DO NOTHING` | Effectively exactly-once storage without distributed transactions | Duplicate inserts cost a little write work |
| Commit offsets only after the DB commit | A crash re-reads instead of losing | Re-reads after a crash |
| One `INSERT … SELECT FROM unnest(arrays)` per batch | One round trip for thousands of rows | Batch failure retries the whole batch (idempotent anyway) |
| TimescaleDB when available, plain Postgres otherwise | Hypertables, compression, continuous aggregates in production; zero-setup locally | Two code paths in `db.Migrate` |
| Postgres instead of Redis for dedup/idempotency | Durable, already there, transactional with the data | Slightly slower than Redis; not the bottleneck |

## Alerting

| Decision | Why |
|---|---|
| Event time (device clock), not arrival time | A device that was offline for 20 minutes must be judged on when the water rose |
| Readings older than 30 min are stored but not alerted on | The present state should not be rewritten by very late data |
| Hysteresis (5 cm) + 20-minute clear time | A level hovering at 59–61 cm would otherwise send an SMS every minute |
| Rate-of-rise rule | A fast rise at 20 cm is more urgent than a slow one at 55 cm |
| Village DANGER when ≥30% of houses are at WARNING or went silent while wet | A drowned sensor stops reporting; silence during a flood is a signal |
| Deterministic alert ids (house + state + triggering seq) | Replaying the log after a crash produces the same ids, so nothing is sent twice |
| Snapshot = state + offsets in one DB transaction | State and position can never disagree after a restore |
| Offline checks only when caught up | After downtime, catching up on the log updates "last seen"; checking earlier would flag every sensor |

## SMS

| Decision | Why |
|---|---|
| `sent_alerts` row written as `sending` before the provider call | Makes a crash in the middle detectable |
| Provider idempotency key + lookup | Resolves "did it go out?" after a crash or a lost response |
| Without lookup (Twilio): resend only DANGER | A duplicate SMS is better than a missed evacuation warning; for anything else, not |
| Rate limit per (recipient, alert kind) | Storm control without ever holding back an escalation |
| Officers get one village message | 500 SMS to one officer helps nobody |

## Machine learning

| Decision | Why |
|---|---|
| Baselines first (persistence, linear trend, the production rule, GBM) | The question is "how much better than a rule?", answered with a number |
| Evaluate on early-warning lead time and false alarms, not only MAE | That is what the family and the officer experience |
| Split by flood event, never by row | Rows of one flood are highly correlated; a row split leaks the answer |
| GRU on raw sequences + village mean + district max | Upstream villages flood first; the district signal is the model's "look upstream" |
| Train in PyTorch, run in Go from exported weights | No Python runtime in the alert path; a unit test proves the Go output matches PyTorch |
| Forecast only houses already ≥10 cm wet, once per minute | Keeps inference cost bounded during a flood |
| Supervised fault detector beats Isolation Forest | Labelled faults exist in simulation; in the field, Isolation Forest is the starting point until labels accumulate |
| Energy: matched (village × hour) comparison + cluster bootstrap | Naive averages mix in weather and location; readings from one house are not independent |

## Known limits (said out loud)

- `mqttd` keeps sessions in memory: if it crashes, messages it already PUBACKed to devices but not yet delivered to the gateway are lost. Use Mosquitto with `persistence true` in production. The chaos suite does not kill `mqttd` for this reason.
- Kestrel has no automatic leader election; during a leader outage the pipeline holds data upstream (gateway, broker, devices) until the leader is back.
- All data is simulated. The models learn the simulator's physics; the same pipeline retrains on real sensor data.
- Assamese SMS templates need review by a native speaker before field use.
