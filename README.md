# Dharohar Sense

**Flood early-warning and home telemetry for climate-resilient rural houses.**
Sensors in every house → MQTT → my own message broker ([Kestrel](https://github.com/levelxpp/Kestrel)) →
storage, a stateful alert engine with an embedded GRU flood forecaster, and idempotent SMS
to families and officers. Every house also gets a tamper-evident QR "Resilience Passport".

It is the software half of *Dharohar*, a business plan I wrote for climate-smart homes in
Assam's flood belt: the plan promises sensors, SMS flood alerts, a passport per house and
a dashboard for government and CSR buyers. This repository builds that, end to end.

> **Data is simulated** (a physical model of floods, temperature and power for 2,000 homes
> in 20 villages, with network outages, clock skew, duplicates and sensor faults). Numbers
> below are measured on that simulation; real ESP32 sensors are the next step.

![dashboard](docs/img/dashboard.png)
![house](docs/img/house.png)

## Results

| | Measured | How |
|---|---|---|
| **No data lost, nothing duplicated under failures** | **977,744 / 977,744** readings stored exactly once; 776 alerts and 788 SMS with 0 duplicates and 0 broken alert chains ([run log](docs/chaos-run.txt)) | `scripts/chaos.sh` during a flood: SIGKILL of ingest (×6), alert engine (×3), notifier mid-send (×3), gateway (×3), both Kestrel followers (30 s), the Kestrel leader (20 s); then `cmd/checker`. The SMS mock also loses 2% of responses after delivering |
| Throughput | **~10,500 readings/s** end to end (MQTT → Kestrel acks=all on 3 replicas → Postgres), DB within 1 s of the gateway | 2,000 devices uploading 70 min of stored backlog at once, on a **2-vCPU VM** running all services, 3 Kestrel nodes and Postgres |
| Alert latency | gateway → SMS accepted: **p50 ≈ 0.08 s, p99 ≈ 0.2 s** in steady state (incl. 40 ms provider latency); p99 ≈ 36 s during the chaos run, when alerts waited out Kestrel outages instead of being lost | `notifier_alert_latency_seconds`, `/api/pipeline` |
| Alert engine | **0.55 µs** per reading (state machine + village rule) | `go test -bench Apply ./internal/alerting` |
| Flood forecast (+30 min) | MAE **6.8 cm** (GRU) vs 7.6 GBM, 22.2 linear trend, 27.2 persistence | 1,110 held-out flood events, split by event |
| Early warning | median **15 min** before the water reaches 60 cm vs 11 min for the rate-of-rise rule; false alarms **8.9%** vs 10.0% | same held-out events, see below |
| Model in production | GRU re-implemented in Go from exported weights, matches PyTorch to **< 0.01 cm**, ~0.25 ms per forecast | `TestMatchesPyTorch`, `alerts_forecast_avg_microseconds` |
| Sensor-fault detection | F1 **0.83**, ROC-AUC **0.95** (supervised GBM) vs 0.59 Isolation Forest vs 0.63 hand rules | stuck / spike / drift / dropout faults, split by event |
| Energy (CSR claim) | Dharohar homes use **28.6% less** electricity (95% CI 26.6–30.1%) and are 3.5 °C cooler indoors | matched village × hour comparison, cluster bootstrap over 2,000 homes; validates the method on simulated data |

## Architecture

```mermaid
flowchart LR
  subgraph field[Homes]
    D[2,000 devices<br/>QoS 1, on-device buffer]
  end
  D -->|MQTT| B[mqttd<br/>persistent sessions]
  B --> G[gateway<br/>batch per partition<br/>ack MQTT after Kestrel]
  G -->|acks=all| K[(Kestrel<br/>3 replicas, 12 partitions)]
  K -->|group: ingest| I[ingest<br/>idempotent batch insert]
  K -->|group: alerting| A[alert engine<br/>state machines + GRU<br/>snapshot+offsets in 1 tx]
  I --> P[(Postgres / TimescaleDB)]
  A -->|alerts topic| K
  A --> P
  K -->|group: notifier| N[notifier<br/>exactly-once SMS]
  N --> S[SMS provider]
  P --> API[api + dashboard<br/>SSE live alerts<br/>passport QR]
```

Two consumer groups read the same telemetry topic, so a slow database can never delay a
flood alert. Every hop is at-least-once with an idempotency key, which adds up to
effectively-once end to end: `(house_id, seq)` for readings, a deterministic id for
alerts, `(alert_id, recipient)` + provider idempotency key for SMS.

## The hard parts

| Problem | What goes wrong | What this does |
|---|---|---|
| Duplicates | QoS 1 redelivery, gateway retries, replay after a crash | `(house_id, seq)` primary key + `ON CONFLICT DO NOTHING`; the engine skips seen `seq` |
| Late and out-of-order data | a device offline for 20 min uploads old readings | alerts run on event time; readings > 30 min late are stored, not alerted on |
| Crashes | a worker dies between write and commit | commit offsets only after the DB commit; the engine saves state + offsets in one transaction |
| Backpressure | Kestrel or Postgres slows down | bounded queues everywhere: gateway stops reading MQTT → broker blocks publishers → devices buffer on flash |
| Flapping and storms | level hovering at 59–61 cm; 500 houses at once | hysteresis + minimum time in state; per-recipient, per-kind rate limit; one village SMS for officers |
| Exactly-once SMS | crash or lost response after the provider accepted | `sending` row before the call, provider lookup by idempotency key after any failure; without lookup, only DANGER is resent |
| Tampering | someone edits a house's repair history | SHA-256 hash chain per house + daily Merkle root over all chain heads |

Testing found real bugs, each now covered by a regression test: the chaos run's checker caught a
WARNING raised by the rate-of-rise rule clearing on the very next reading (flapping); an
engine test caught the forecaster re-alerting every minute; running Kestrel under 12
concurrent `acks=all` producers exposed worker-thread starvation (fixed by sizing the
leader's pool; documented). See [docs/decisions.md](docs/decisions.md) for every design choice and its cost.

## Machine learning

**Flood forecasting.** From the last 60 minutes of the house's level, its village mean and
the highest village mean in the district (upstream villages flood first), predict the level
10/20/30 minutes ahead. Compared on 1,110 held-out floods (plus near-misses and calm periods):

![early warning](docs/img/early_warning.png)

![forecast error](docs/img/forecast_mae.png)

![example](docs/img/example_flood.png)

The GRU is trained in PyTorch, exported as JSON weights, and run inside the Go alert engine
(no Python in production). When it forecasts ≥ 60 cm for a house that is still below it, the
family gets a `WARNING_EXPECTED` SMS.

**Sensor faults.** Stuck, spiking, drifting and dropping-out sensors are injected with labels;
features compare a house with itself and its village (a flood raises the whole village, a
fault does not). Results in `ml/artifacts/anomaly_metrics.json`.

**Energy savings.** Dharohar homes vs conventional control homes in the same villages:
compared within (village × hour) cells, with a cluster bootstrap over houses for the 95% CI.
`ml/energy.py`, results in `ml/artifacts/energy_metrics.json`. On simulated data this
validates the method, not the claim.

## Run it

```bash
# Everything in Docker
docker compose up --build            # dashboard on http://localhost:8080

# Or locally: Go 1.24+, Postgres, and a built Kestrel broker
make up KESTREL_BIN=../Kestrel/build/kestrel-broker
make chaos                           # ~10 min of failures, then the end-to-end check
make test bench
make train figures                   # regenerate data, retrain, re-export the model
```

Twilio: `SMS_PROVIDER=twilio TWILIO_ACCOUNT_SID=… TWILIO_AUTH_TOKEN=… TWILIO_FROM=… bin/notifier`.

## Layout

```
cmd/       sim · mqttd · gateway · ingest · alerts · notifier · smsmock · api · seed · checker · gendata
internal/  kestrel (Go client) · mqtt (3.1.1 client+broker) · alerting · forecast (GRU in Go)
           passport · telemetry · fleet · simulate · sms · metrics · db
ml/        train_forecast.py · anomaly.py · energy.py · figures.py · artifacts/
scripts/   run-local.sh · chaos.sh · stop/reset
docs/      decisions.md · walkthrough.md
```

Only one third-party Go dependency (`lib/pq`); the MQTT stack, Kestrel client, metrics
exporter and GRU inference are written here.

## Limits

- `mqttd` keeps sessions in memory; use Mosquitto with persistence in production.
- Kestrel failover is manual; during a leader outage data waits upstream.
- Simulated data: the models learn the simulator. The pipeline is ready to retrain on real sensors.
