### Pulse: High-Throughput Event Streaming System
Pulse is a distributed event ingestion system built in Go. It handles high-volume telemetry data via gRPC, buffers it through Kafka, processes it with a background worker, and stores real-time aggregations in Redis.

The entire stack is fully observable with Prometheus, Grafana, and pprof.

## Architecture
Ingestion: gRPC Server (Go)

Buffer: Apache Kafka

Processing: Background Worker (Go) with Dead Letter Queue (DLQ) pattern

Storage: Redis

Observability: Prometheus, Grafana, and Go pprof

## Prerequisites
- Docker & Docker Compose

- Make (optional, but recommended for easy commands)

## Quick Start

1. Generate classes: run `make proto` or `protoc --go_out=. --go_opt=module=pulse --go-grpc_out= --go-grpc_opt=module=pulse api/proto/pulse.proto`

2. Start the Infrastructure (Kafka, Redis, Server, Processor, Monitoring) in background mode:
`make up` or `docker compose up -d --build`

3. Generate Load: run the Load Generator to simulate 5 concurrent devices sending thousands of events per second:
`make run-loadgen` or `docker compose run --rm loadgen`

4. Stop the System: `make down` or `docker compose down`

## Observability & Monitoring
- Grafana Dashboards URL: http://localhost:3000

- Login (usr/psw): admin / admin

## Setup:

Go to Connections > Data Sources > Prometheus.

Set URL to http://prometheus:9090 and Save.

Useful metrics:

- `rate(grpc_server_handled_total[1m]) (Ingestion RPS)`

- `rate(pulse_events_processed_total[1m]) (Processing Rate)`

- `sum(rate(grpc_server_handling_seconds_bucket[1m])) by (le)`

## Prometheus
URL: http://localhost:9090

Check pulse-server and pulse-processor status: http://localhost:9090/targets

## pprof
Both the Server and Processor expose standard Go profiling endpoints on port :2112.

Index: http://localhost:2112/debug/pprof/

- Memory Profile: `go tool pprof http://localhost:2112/debug/pprof/heap`
- CPU Profile: `go tool pprof http://localhost:2112/debug/pprof/profile?seconds=30`
- Goroutines: `http://localhost:2112/debug/pprof/goroutine?debug=1`

## Http APIs
Use these to query Redis:
```
curl http://localhost:8080/stats

curl http://localhost:8080/stats/worker-2
```