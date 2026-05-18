.PHONY: up down restart logs health init-db producer consumer test clean build

# ─── Infrastructure ───────────────────────────────────────────────────────────
up:
	docker-compose up -d
	@echo "Waiting for services..."
	@sleep 5
	@docker-compose ps

down:
	docker-compose down

clean:
	docker-compose down -v --remove-orphans
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true
	find . -type f -name "*.pyc" -delete 2>/dev/null; true

restart:
	docker-compose restart producer consumer

logs:
	docker-compose logs -f --tail=100

logs-producer:
	docker-compose logs -f producer

logs-consumer:
	docker-compose logs -f consumer

# ─── Local Dev ────────────────────────────────────────────────────────────────
infra:
	docker-compose up -d zookeeper kafka postgres grafana
	@echo "Infrastructure ready. Run 'make init-db' next."

init-db:
	PYTHONPATH=. python scripts/init_db.py

producer:
	PYTHONPATH=. python -m src.producer.heartbeat_producer

consumer:
	PYTHONPATH=. python -m src.consumer.heartbeat_consumer

health:
	PYTHONPATH=. python scripts/health_check.py

# ─── Tests ────────────────────────────────────────────────────────────────────
install:
	pip install -r requirements.txt

test:
	PYTHONPATH=. python -m pytest tests/ -v --tb=short

test-unit:
	PYTHONPATH=. python -m pytest tests/ -v -m "not integration"

test-integration:
	PYTHONPATH=. python -m pytest tests/ -v -m integration

test-cov:
	PYTHONPATH=. python -m pytest tests/ -v --cov=src --cov-report=html --cov-report=term-missing

# ─── Database Utilities ───────────────────────────────────────────────────────
psql:
	docker exec -it heartbeat_postgres psql -U heartbeat_user -d heartbeat_db

db-stats:
	docker exec heartbeat_postgres psql -U heartbeat_user -d heartbeat_db \
		-c "SELECT status, COUNT(*) FROM heartbeat_readings GROUP BY status ORDER BY count DESC;"

build:
	docker-compose build --no-cache
