# Common tasks. KESTREL_BIN must point at a built Kestrel broker for the local stack.
KESTREL_BIN ?= ../kestrel/build/kestrel-broker
HOUSES ?= 2000

.PHONY: build test bench up down reset chaos check data train figures energy anomaly

build:
	go build -o bin/ ./cmd/...

test:
	go vet ./... && go test -race -count=1 ./...

bench:
	go test -run xxx -bench . ./internal/...

up: build            ## start the whole pipeline locally (no Docker)
	KESTREL_BIN=$(KESTREL_BIN) HOUSES=$(HOUSES) ./scripts/run-local.sh

down:
	./scripts/stop-local.sh

reset:
	./scripts/reset-local.sh

chaos:               ## kill components under load, then verify nothing was lost or duplicated
	KESTREL_BIN=$(KESTREL_BIN) ./scripts/chaos.sh

check:
	bin/checker --report run/sim-report.json

data:                ## training data for the ML models
	go run ./cmd/gendata --scenarios 300 --out ml/data/floods.csv

train: data
	python3 ml/train_forecast.py && cp ml/artifacts/flood_gru.json internal/forecast/

anomaly:
	python3 ml/anomaly.py

energy:
	python3 ml/energy.py

figures:
	cd ml && python3 figures.py --artifacts artifacts --out ../docs/img
