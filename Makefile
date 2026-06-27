# Makefile — operational shortcuts for the CDC streaming pipeline.
# Targets are ordered roughly in the sequence you'd run them.

.PHONY: help up down register-connector connector-status simulate stream inspect test lint clean logs

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-22s %s\n", $$1, $$2}'

up:  ## Start the full stack (postgres, kafka, connect, spark)
	docker compose up -d
	@echo "Waiting for services to become healthy..."
	@sleep 5
	docker compose ps

down:  ## Stop and remove the stack
	docker compose down

register-connector:  ## Register the Debezium Postgres connector
	curl -sf -X POST -H "Content-Type: application/json" \
		--data @config/debezium-connector.json \
		http://localhost:8083/connectors | python3 -m json.tool

connector-status:  ## Check connector status (should show RUNNING)
	curl -sf http://localhost:8083/connectors/inventory-connector/status | python3 -m json.tool

stream:  ## Launch the Spark Structured Streaming SCD2 job (runs in foreground)
	docker compose exec spark bash /app/scripts/submit_stream.sh

simulate:  ## Apply INSERT/UPDATE/DELETE changes to the source DB
	docker compose exec -T postgres psql -U postgres -d inventory_db < sql/02_simulate_changes.sql
	@echo "Changes applied. Watch the streaming job pick them up, then run: make inspect"

inspect:  ## Print the SCD2 dimension history
	docker compose exec spark /opt/spark/bin/spark-submit \
		--packages io.delta:delta-spark_2.12:3.2.0 \
		/app/scripts/inspect_dimension.py

test:  ## Run the unit test suite (no docker stack needed)
	PYTHONPATH=src python3 -m pytest tests/ -v

lint:  ## Run ruff lint checks
	ruff check src/ tests/

clean:  ## Remove local pyc/cache artifacts
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true

logs:  ## Tail logs from all services
	docker compose logs -f
