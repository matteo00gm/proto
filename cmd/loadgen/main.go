package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	pb "pulse/api/gen"
	"pulse/internal/config"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	// Load Envs
	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	// Duration requires parsing strings like "30s", "1m", "500ms"
	duration, err := time.ParseDuration(cfg.DurationStr)
	if err != nil {
		logger.Warn("Invalid DURATION format, defaulting to 30s", "input", cfg.DurationStr, "error", err)
		duration = 30 * time.Second
	}

	// Establish a single gRPC connection.
	// gRPC is designed to multiplex many concurrent requests over one TCP connection.
	conn, err := grpc.NewClient(cfg.ServerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("failed to connect to server", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	client := pb.NewIngestionClient(conn)

	logger.Info("starting load test", "workers", cfg.Workers, "duration", duration)

	// Use atomic integers for counters to avoid race conditions.
	var successCount uint64
	var failureCount uint64

	// WaitGroup ensures we wait for all workers to finish before printing results.
	var wg sync.WaitGroup

	// Create a context that will cancel automatically after the specified duration.
	// This signals all workers to stop.
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	start := time.Now()

	// Launch the worker pool.
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(ctx, client, id, &successCount, &failureCount, logger)
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Calculate and print the report.
	total := successCount + failureCount
	rps := float64(successCount) / elapsed.Seconds()

	fmt.Printf("\n--- Test Results ---\n")
	fmt.Printf("Total Requests: %d\n", total)
	fmt.Printf("Success:        %d\n", successCount)
	fmt.Printf("Failures:       %d\n", failureCount)
	fmt.Printf("Duration:       %v\n", elapsed)
	fmt.Printf("RPS:            %.2f\n", rps)
}

// runWorker loops and sends requests until the context is done.
func runWorker(ctx context.Context, client pb.IngestionClient, id int, success, failure *uint64, logger *slog.Logger) {
	// Ensure uniqueness across workers.
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))

	// Pre-allocate request to reduce GC pressure
	req := &pb.EventRequest{
		DeviceId: fmt.Sprintf("worker-%d", id),
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
			// 10% chance to send a negative value (Invalid)
			// 90% chance to send a positive value (Valid)
			if rng.Float32() < 0.1 {
				req.Value = -10.0 // this wil go into the DLQ
				logger.Info("Injecting poison pill", "worker", id)
			} else {
				req.Value = rng.Float32() * 100
			}

			req.Timestamp = time.Now().UnixMicro()

			// Send Request
			resp, err := client.SendEvent(context.Background(), req)

			if err != nil || !resp.Success {
				atomic.AddUint64(failure, 1)
				continue
			}

			atomic.AddUint64(success, 1)
		}
	}
}
