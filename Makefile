# =============================================================================
# StreamLab Makefile
# =============================================================================
# Common commands for the streaming lab

.PHONY: up down clean logs status query help

# Default target
help:
	@echo "StreamLab - Available commands:"
	@echo ""
	@echo "  make up          Start all services (init runs automatically)"
	@echo "  make down        Stop all services"
	@echo "  make clean       Stop services and delete all data volumes"
	@echo "  make logs        Follow logs from all services"
	@echo "  make status      Show status of all containers"
	@echo "  make query       Open DuckDB shell to query Iceberg tables"
	@echo ""

# Start all services
up:
	docker-compose up -d

# Stop all services
down:
	docker-compose down

# Stop services and remove volumes (fresh start)
clean:
	docker-compose down -v --remove-orphans

# Follow logs from all services
logs:
	docker-compose logs -f

# Show container status
status:
	@echo "Container Status:"
	@docker-compose ps
	@echo ""
	@echo "Service URLs:"
	@echo "  Kafka UI:      http://localhost:8080"
	@echo "  Flink:         http://localhost:8081"
	@echo "  MinIO:         http://localhost:9001"
	@echo "  Grafana:       http://localhost:3000"
	@echo "  Prometheus:    http://localhost:9090"
	@echo "  DynamoDB Admin: http://localhost:8001"

# Query Iceberg tables with DuckDB
query:
	@./scripts/query.sh
