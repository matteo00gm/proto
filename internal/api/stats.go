package api

import (
	"encoding/json"
	"net/http"

	"pulse/internal/storage"
)

type StatsHandler struct {
	store *storage.RedisStore
}

func NewStatsHandler(store *storage.RedisStore) *StatsHandler {
	return &StatsHandler{
		store: store,
	}
}

func (h *StatsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	stats, err := h.store.GetStats(r.Context())
	if err != nil {
		http.Error(w, "Failed to fetch stats", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(stats); err != nil {
		http.Error(w, "Failed to encode response", http.StatusInternalServerError)
	}
}
