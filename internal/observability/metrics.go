package observability

import (
	"log/slog"
	"net/http"
	"net/http/pprof"
	"pulse/internal/storage"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

// GetInterceptors returns the standard Prometheus interceptors for gRPC
func GetInterceptors() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return grpc_prometheus.UnaryServerInterceptor, grpc_prometheus.StreamServerInterceptor
}

// RegisterPrometheus attaches the gRPC server to the global Prometheus collector.
// must be called after the gRPC server is created and before it starts serving.
func RegisterPrometheus(s *grpc.Server) {
	grpc_prometheus.EnableHandlingTimeHistogram()
	grpc_prometheus.Register(s)
}

// StartMetricsServer starts a background HTTP server both for Prometheus scraping and for calling pprof
func StartMetricsServer(addr string, store *storage.RedisStore, logger *slog.Logger) {
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())

		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

		logger.Info("Metrics server listening", "addr", addr)

		// This server is for internal diagnostics, so we just log errors rather than crashing the app
		if err := http.ListenAndServe(addr, mux); err != nil {
			logger.Error("Metrics server failed", "error", err)
		}
	}()
}

// NewProcessorMetrics returns a counter specifically for the Kafka processor
// using promauto to automatically register it with the default registry
func NewProcessorMetrics() prometheus.Counter {
	return promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulse_events_processed_total",
		Help: "The total number of events processed from Kafka",
	})
}
