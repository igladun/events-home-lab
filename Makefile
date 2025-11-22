up:
	docker-compose up -d

down:
	docker-compose down
	-docker volume rm events-home-lab_kafka-data events-home-lab_flink-data events-home-lab_minio-data events-home-lab_grafana-data

setup:
	./scripts/create-topics.sh
	./scripts/register-schemas.sh
	./scripts/create-dynamodb-table.sh

clean: down

