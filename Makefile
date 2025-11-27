.PHONY: up down setup clean

up:
	docker-compose up -d

down:
	docker-compose down

setup:
	./scripts/create-topics.sh
	./scripts/register-schemas.sh
	./scripts/create-dynamodb-table.sh

clean:
	docker-compose down --volumes

