# ============================================================
# Makefile — Comandos del Workshop
# Uso: make <comando>
# ============================================================

.PHONY: help setup build up down logs status topics inspect clean

# Colores para output
GREEN  = \033[0;32m
YELLOW = \033[1;33m
RESET  = \033[0m

help: ## Muestra esta ayuda
	@echo ""
	@echo "$(GREEN)Weather Data Platform Workshop$(RESET)"
	@echo "──────────────────────────────────────"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  $(YELLOW)%-18s$(RESET) %s\n", $$1, $$2}'
	@echo ""

setup: ## Copia .env.example a .env (primer uso)
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "$(GREEN)✅ .env creado. Edita WEATHER_LATITUDE, WEATHER_LONGITUDE, WEATHER_CITY$(RESET)"; \
	else \
		echo "$(YELLOW)⚠️  .env ya existe — no se sobreescribió$(RESET)"; \
	fi

build: ## Construye todas las imágenes Docker
	docker compose build

up: ## Levanta todos los servicios
	docker compose up -d
	@echo ""
	@echo "$(GREEN)✅ Plataforma levantada$(RESET)"
	@echo "   Dashboard:  http://localhost:8501"
	@echo "   Airflow:    http://localhost:8081  (admin/admin)"
	@echo "   Kafka UI:   http://localhost:8080"

down: ## Detiene todos los servicios
	docker compose down

clean: ## Detiene y elimina volúmenes (borra datos SQLite)
	docker compose down -v
	rm -f ./data/weather.sqlite ./data/weather.sqlite-wal ./data/weather.sqlite-shm
	@echo "$(YELLOW)⚠️  Datos eliminados$(RESET)"

logs: ## Muestra logs del producer y consumer en vivo
	docker compose logs -f producer consumer

logs-all: ## Muestra logs de todos los servicios
	docker compose logs -f

status: ## Estado de todos los containers
	@docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

topics: ## Lista topics de Kafka
	docker exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--list

topics-detail: ## Detalle de particiones del topic weather_events
	docker exec kafka kafka-topics \
		--bootstrap-server localhost:9092 \
		--describe \
		--topic weather_events

lag: ## Muestra consumer lag
	docker exec kafka kafka-consumer-groups \
		--bootstrap-server localhost:9092 \
		--group weather_consumer_group \
		--describe

inspect-db: ## Consulta SQLite directamente
	@docker exec weather-consumer python3 -c "\
import sqlite3, os; \
path = os.getenv('SQLITE_PATH', '/data/weather.sqlite'); \
conn = sqlite3.connect(path); \
rows = conn.execute('SELECT COUNT(*) FROM weather_events').fetchone()[0]; \
print(f'\n=== Total rows: {rows} ==='); \
cur = conn.execute('SELECT city, temp_celsius, weather_desc, event_timestamp FROM weather_events ORDER BY event_timestamp DESC LIMIT 5'); \
print('\n=== Last 5 events ==='); \
[print(r) for r in cur.fetchall()]; \
conn.close()"

check: ## Diagnóstico completo del pipeline
	docker exec weather-consumer python3 /app/scripts/check_pipeline.py

watch-messages: ## Ver mensajes Kafka en tiempo real
	docker exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic weather_events \
		--from-beginning \
		--property print.key=true