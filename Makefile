# =============================================================================
# StreamLab Makefile
# =============================================================================
# Common commands for the streaming lab

.PHONY: up down clean logs status urls build-flink rebuild help

# Default target
help:
	@echo "StreamLab - Available commands:"
	@echo ""
	@echo "  make up          Start all services (init runs automatically)"
	@echo "  make down        Stop all services"
	@echo "  make clean       Stop services and delete all data volumes"
	@echo "  make logs        Follow logs from all services"
	@echo "  make status      Show status of all containers"
	@echo "  make urls        Show service URLs"
	@echo "  make build-flink Build the Flink job JAR"
	@echo "  make rebuild     Rebuild and restart everything"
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

# Show service URLs
urls:
	@echo "Service URLs:"
	@echo "  Kafka UI:      http://localhost:8080"
	@echo "  Flink:         http://localhost:8081"
	@echo "  MinIO:         http://localhost:9001  (admin/password)"
	@echo "  Grafana:       http://localhost:3000  (admin/admin)"
	@echo "  Prometheus:    http://localhost:9090"

# Build the Flink job JAR using Maven container
build-flink:
	@echo "Building Flink job JAR..."
	docker-compose --profile build run --rm flink-job-builder \
		mvn -f /workspace/pom.xml clean package -DskipTests
	@mkdir -p jars
	cp flink-job/target/flink-orders-job-0.1.0-SNAPSHOT.jar jars/
	@echo "✓ JAR copied to jars/"

# Full rebuild: clean, build, and start
rebuild: clean build-flink up
	@echo "✓ Rebuild complete"
