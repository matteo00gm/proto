.PHONY: proto run-server run-loadgen

PPROF_URl ?= http://localhost:6060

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
	@echo "Building Server..."
	go build -o server.exe ./cmd/server/main.go
	@echo "Starting Server..."
	.\server.exe
	
run-consumer:
	@echo "Building Processor..."
	go build -o processor.exe ./cmd/processor/main.go
	@echo "Starting Processor..."
	.\processor.exe

run-producer:
	@echo "Building Load Generator..."
	go build -o loadgen.exe ./cmd/loadgen/main.go
	@echo "Firing Cannon..."
	.\loadgen.exe -workers 10 -duration 20s

# check cpu usage
run-pprof:
	@echo "Profiling pprof on $(PPROF_URl)..."
	go tool pprof -top -seconds 5 $(PPROF_URl)/debug/pprof/profile