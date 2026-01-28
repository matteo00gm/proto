package api

import (
	"errors"
	"log/slog"
	"net/http"
	"pulse/internal/storage"
)

type Server struct {
	addr   string
	store  *storage.RedisStore
	logger *slog.Logger
}

func NewServer(addr string, store *storage.RedisStore, logger *slog.Logger) *Server {
	return &Server{
		addr:   addr,
		store:  store,
		logger: logger,
	}
}

func (s *Server) Start() {
	mux := http.NewServeMux()

	statsHandler := NewStatsHandler(s.store)
	mux.Handle("/stats", statsHandler)

	s.logger.Info("Stats server listening", "addr", s.addr)

	if err := http.ListenAndServe(s.addr, mux); err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.logger.Error("Stats server failed", "error", err)
	}
}
