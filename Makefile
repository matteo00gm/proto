.PHONY: proto run-server run-loadgen

# Generates Go code from the Protocol Buffer definitions.
# It creates the 'api/gen' directory if it does not exist.
proto:
	@echo "Generating Protobuf code..."
	if not exist api\gen mkdir api\gen
	protoc --go_out=. --go_opt=module=pulse \
	       --go-grpc_out=. --go-grpc_opt=module=pulse \
	       api/proto/pulse.proto

# Runs the gRPC server.
run-server:
	go run cmd/server/main.go

# Runs the load generator with default settings (10 workers, 5 seconds).
run-loadgen:
	go run cmd/loadgen/main.go -workers 10 -duration 5s