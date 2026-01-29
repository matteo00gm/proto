package rest

import (
	"log/slog"
	"net/http"
	"time"
)

// NewServer creates a pre-configured HTTP server.
func NewServer(addr string, handler *Handler, logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	return &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}
}
