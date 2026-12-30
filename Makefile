.PHONY: help install lint test dbt-parse up down logs ingest load dbt-run dbt-test local-install local-load local-build ask ask-ui stream-install stream-up stream-replay stream-finish stream-live stream-check stream-down stream-reset

DATE ?= $(shell date +%F)

help:
	@echo "Olist Data Platform"
	@echo ""
	@echo "  make install    create the Python environment"
	@echo "  make lint       run ruff"
	@echo "  make test       run the Python tests"
	@echo "  make dbt-parse  check the dbt project compiles"
	@echo "  make up         start Postgres and Airflow"
	@echo "  make down       stop the stack"
	@echo "  make logs       follow Airflow scheduler logs"
	@echo "  make ingest     Postgres to GCS      (DATE=YYYY-MM-DD)"
	@echo "  make load       GCS to BigQuery      (DATE=YYYY-MM-DD)"
	@echo "  make dbt-run    build all dbt models"
	@echo "  make dbt-test   run all dbt tests"
	@echo ""
	@echo "Without GCP:"
	@echo "  make local-install  install dbt with DuckDB"
	@echo "  make local-load     CSVs to data/olist.duckdb"
	@echo "  make local-build    build and test all models on DuckDB"
	@echo "  make ask            ask the data a question (Q=\"...\")"
	@echo "  make ask-ui         ask the data in a browser (DB=data/olist.duckdb)"
	@echo ""
	@echo "Order stream (needs Docker):"
	@echo "  make stream-install install the stream's Python packages"
	@echo "  make stream-up      start Kafka and Spark"
	@echo "  make stream-replay  play the orders into Kafka (ARGS=\"--from 2017-11-20 --to 2017-11-27\")"
	@echo "  make stream-live    watch the replay in a browser"
	@echo "  make stream-finish  close the last days, if a replay could not"
	@echo "  make stream-check   compare the stream with the batch marts (after make local-build)"
	@echo "  make stream-down    stop them, keep the data"
	@echo "  make stream-reset   start again from empty (old tables move to data/stream.old-*)"

install:
	./ops/setup_env.sh

lint:
	ruff check pipelines orchestration tests bi assistant streaming

test:
	pytest tests orchestration/airflow/tests -q

dbt-parse:
	cd transformation/dbt && dbt parse --profiles-dir .

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

ingest:
	python pipelines/postgres_to_gcs.py --date $(DATE)

load:
	python pipelines/load_gcs_to_bq.py --date $(DATE)

dbt-run:
	cd transformation/dbt && dbt run --profiles-dir .

dbt-test:
	cd transformation/dbt && dbt test --profiles-dir .

local-install:
	pip install -r requirements/local.txt

local-load:
	python pipelines/load_csv_to_duckdb.py

local-build:
	cd transformation/dbt && dbt build --profiles-dir . --target local

# the shell reads Q from the environment, so quotes in a question are safe.
# $(value) stops make from expanding a $ in the question.
override export Q := $(value Q)
ask:
	python -m assistant "$$Q"

# python -m puts the repository on the import path
DB ?= data/olist.duckdb
ask-ui:
	ASSISTANT_DB="$(DB)" python -m streamlit run assistant/dashboard.py

STREAM_COMPOSE = STREAM_UID=$(shell id -u) STREAM_GID=$(shell id -g) docker compose -f streaming/docker-compose.yml
STREAM_TOPIC = olist.order-events.v1
# below this a container would be killed for memory
STREAM_MIN_MB ?= 4500

stream-up:
	@awk -v need=$(STREAM_MIN_MB) '/MemAvailable/ { have = int($$2 / 1024); if (have < need) { \
		printf "Only %d MB of memory is free, %d MB is needed. Stop Airflow, Metabase or Ollama.\n", have, need; exit 1 } }' /proc/meminfo
	mkdir -p data/stream
	$(STREAM_COMPOSE) up -d --wait kafka
	$(STREAM_COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
		--create --if-not-exists --topic $(STREAM_TOPIC) --partitions 3 --replication-factor 1
	$(STREAM_COMPOSE) up -d --build spark

stream-install:
	pip install -r requirements/streaming.txt

stream-replay:
	python -m streaming.replay $(ARGS)

stream-finish:
	python -m streaming.replay --finish

stream-live:
	python -m streamlit run streaming/live.py

stream-check:
	python pipelines/load_stream_to_duckdb.py
	cd transformation/dbt && dbt build --profiles-dir . --target local --vars '{streaming: true}' \
		--select path:models/streaming source:raw_stream+

stream-down:
	$(STREAM_COMPOSE) stop

# the topic lives in the Kafka container, the checkpoints and tables in data/stream
stream-reset:
	$(STREAM_COMPOSE) down
	if [ -d data/stream ]; then mv data/stream data/stream.old-$$(date +%Y%m%d-%H%M%S); fi
