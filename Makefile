.PHONY: up down logs run-loadgen proto

# Generate Proto code (Still runs locally on Windows, requires protoc installed)
proto:
	protoc --go_out=. --go_opt=module=pulse --go-grpc_out=. --go-grpc_opt=module=pulse api/proto/pulse.proto

# Start the full platform (Server, Processor, Kafka, Redis)
up:
	@echo "Starting platform..."
	docker compose up -d --build server processor kafka redis

# Stop everything and remove containers
down:
	@echo "Stopping platform..."
	docker compose down

# Tail logs for all services
logs:
	docker compose logs -f

# Run the Load Generator (The Cannon)
run-loadgen:
	@echo "Firing Load Generator..."
	docker compose run --rm loadgen