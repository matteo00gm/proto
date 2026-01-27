package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	pb "pulse/api/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	// Parse command-line arguments to allow easy tuning of the test.
	workers := flag.Int("workers", 10, "number of concurrent worker routines")
	duration := flag.Duration("duration", 5*time.Second, "duration of the test")
	serverAddr := flag.String("addr", "localhost:50051", "server address")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	// Establish a single gRPC connection.
	// gRPC is designed to multiplex many concurrent requests over one TCP connection.
	conn, err := grpc.NewClient(*serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Error("failed to connect to server", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	client := pb.NewIngestionClient(conn)

	logger.Info("starting load test", "workers", *workers, "duration", *duration)

	// Use atomic integers for counters to avoid race conditions.
	var successCount uint64
	var failureCount uint64

	// WaitGroup ensures we wait for all workers to finish before printing results.
	var wg sync.WaitGroup

	// Create a context that will cancel automatically after the specified duration.
	// This signals all workers to stop.
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	start := time.Now()

	// Launch the worker pool.
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(ctx, client, id, &successCount, &failureCount)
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
func runWorker(ctx context.Context, client pb.IngestionClient, id int, success, failure *uint64) {
	// Pre-allocate the request object to minimize memory allocation in the loop.
	req := &pb.EventRequest{
		DeviceId: fmt.Sprintf("worker-%d", id),
		Value:    42.0,
	}

	for {
		select {
		case <-ctx.Done():
			// The test duration has passed, stop working.
			return
		default:
			// Update the timestamp for the new request.
			req.Timestamp = time.Now().UnixMicro()

			resp, err := client.SendEvent(context.Background(), req)

			if err != nil {
				atomic.AddUint64(failure, 1)
				continue
			}

			if !resp.Success {
				atomic.AddUint64(failure, 1)
				continue
			}

			atomic.AddUint64(success, 1)
		}
	}
}
